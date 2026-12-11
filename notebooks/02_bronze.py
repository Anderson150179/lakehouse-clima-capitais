# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Landing → Bronze (Auto Loader)
# MAGIC
# MAGIC **Notebook único, parametrizado pela fatia** (widget `uf`, mais `ano`). A pasta de origem e o checkpoint
# MAGIC são derivados da fatia; o destino é a tabela única `bronze.open_meteo_clima_raw`, que guarda a fatia na coluna `_uf`.
# MAGIC
# MAGIC - Cada arquivo JSON vira **1 linha** na Bronze (a resposta da API como veio, arrays dentro de `daily`).
# MAGIC - Auto Loader com `availableNow` + checkpoint por fatia: arquivos já lidos não são lidos de novo, então
# MAGIC   rodar o Job duas vezes não duplica a Bronze.
# MAGIC - Schema explícito (em vez de inferido): se a API mudar um tipo, o valor vai para `_rescued_data` em vez de quebrar em silêncio.
# MAGIC - **Checagem Bronze x landing:** nº de arquivos na pasta da fatia = nº de linhas da fatia na Bronze.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, StringType, DoubleType,
                               IntegerType, ArrayType, MapType)

dbutils.widgets.text("catalog", "clima_brasil")
dbutils.widgets.text("ano", "2025")
dbutils.widgets.text("uf", "SP")

catalog = dbutils.widgets.get("catalog")
ano = dbutils.widgets.get("ano")
uf = dbutils.widgets.get("uf").strip().upper()
assert uf in CAPITAIS, f"UF inválida: {uf}"

origem = caminho_fatia(catalog, uf, ano)
checkpoint = f"/Volumes/{catalog}/bronze/checkpoints/open_meteo_clima_raw/{uf}_{ano}"
tabela = f"{catalog}.{TABELA_BRONZE}"
print(f"Origem: {origem}\nCheckpoint: {checkpoint}\nDestino: {tabela}")

# COMMAND ----------

schema = StructType([
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("generationtime_ms", DoubleType()),
    StructField("utc_offset_seconds", IntegerType()),
    StructField("timezone", StringType()),
    StructField("timezone_abbreviation", StringType()),
    StructField("elevation", DoubleType()),
    StructField("daily_units", MapType(StringType(), StringType())),
    StructField("daily", StructType([
        StructField("time", ArrayType(StringType())),
        StructField("weather_code", ArrayType(IntegerType())),
        StructField("temperature_2m_max", ArrayType(DoubleType())),
        StructField("temperature_2m_min", ArrayType(DoubleType())),
        StructField("precipitation_sum", ArrayType(DoubleType())),
        StructField("precipitation_hours", ArrayType(DoubleType())),
        StructField("wind_speed_10m_max", ArrayType(DoubleType())),
    ])),
])

fluxo = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("multiLine", "true")
    .schema(schema)
    .load(origem)
    .select(
        "*",
        F.lit(uf).alias("_uf"),
        F.lit(int(ano)).alias("_ano"),
        F.col("_metadata.file_path").alias("_arquivo"),
        F.col("_metadata.file_modification_time").alias("_arquivo_modificado_em"),
        F.current_timestamp().alias("_ingerido_em"),
    )
)

consulta = (
    fluxo.writeStream
    .option("checkpointLocation", checkpoint)
    .trigger(availableNow=True)
    .toTable(tabela)
)
consulta.awaitTermination()

spark.sql(f"COMMENT ON TABLE {tabela} IS 'Bronze: 1 linha por arquivo JSON da Open-Meteo (1 capital x 1 ano x 1 extração). Arrays crus em daily.'")

# COMMAND ----------

# MAGIC %md ### Checagem: Bronze x landing (fatia)

# COMMAND ----------

arquivos_landing = [f for f in dbutils.fs.ls(origem) if f.name.endswith(".json")]
linhas_bronze = (spark.table(tabela)
                 .where((F.col("_uf") == uf) & (F.col("_ano") == int(ano)))
                 .select("_arquivo").distinct().count())

print(f"{uf}/{ano}: {len(arquivos_landing)} arquivo(s) no landing | {linhas_bronze} arquivo(s) na Bronze")
assert len(arquivos_landing) == linhas_bronze, "Bronze e landing divergem para a fatia"

duplicados = (spark.table(tabela).where(F.col("_uf") == uf)
              .groupBy("_arquivo").count().where("count > 1").count())
assert duplicados == 0, f"{duplicados} arquivo(s) ingerido(s) mais de uma vez"
print("OK: Bronze bate com o landing, sem duplicatas")
