# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Bronze → Silver (contrato + qualidade + MERGE)
# MAGIC
# MAGIC **Grão:** 1 linha por capital (`uf`) por dia (`data`), no fuso local da capital.
# MAGIC
# MAGIC **Chave do MERGE:** `(uf, data)`. A Open-Meteo não tem id por registro, mas a combinação local + dia é estável:
# MAGIC a coordenada de cada UF é fixa no `00_config`.
# MAGIC
# MAGIC **Versão:** a API não devolve "última atualização". Usamos `_ingerido_em` da Bronze (momento da ingestão do arquivo).
# MAGIC Uma extração mais nova do mesmo dia substitui a antiga, porque a Open-Meteo revisa os dados recentes da reanálise ERA5.
# MAGIC O MERGE só atualiza quando `origem.versao > destino.versao`, então rodar de novo com a mesma Bronze afeta **0 linhas**.
# MAGIC
# MAGIC **Escopo:** só dias do ano do parâmetro `ano` e só as 27 capitais do `00_config`. As contagens de cada etapa são impressas abaixo.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from pyspark.sql import functions as F, Window

dbutils.widgets.text("catalog", "clima_brasil")
dbutils.widgets.text("ano", "2025")
catalog = dbutils.widgets.get("catalog")
ano = int(dbutils.widgets.get("ano"))

bronze_tbl = f"{catalog}.{TABELA_BRONZE}"
silver_tbl = f"{catalog}.{TABELA_SILVER}"
dq_tbl = f"{catalog}.{TABELA_DQ}"

# COMMAND ----------

# MAGIC %md ## 1. Contrato da Silver

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {silver_tbl} (
  uf                 STRING    NOT NULL COMMENT 'Sigla da UF da capital (fatia da extração). Parte da chave.',
  cidade             STRING    NOT NULL COMMENT 'Nome da capital',
  regiao             STRING    NOT NULL COMMENT 'Região do IBGE',
  data               DATE      NOT NULL COMMENT 'Dia no fuso local da capital. Parte da chave.',
  codigo_tempo       INT                COMMENT 'Código WMO do tempo predominante no dia',
  temp_max_c         DOUBLE             COMMENT 'Temperatura máxima a 2 m (°C)',
  temp_min_c         DOUBLE             COMMENT 'Temperatura mínima a 2 m (°C)',
  precipitacao_mm    DOUBLE    NOT NULL COMMENT 'Precipitação total do dia (mm)',
  horas_precipitacao DOUBLE             COMMENT 'Horas com precipitação no dia',
  vento_max_kmh      DOUBLE             COMMENT 'Velocidade máxima do vento a 10 m (km/h)',
  latitude_grade     DOUBLE             COMMENT 'Latitude do ponto de grade usado pela API (difere um pouco da pedida)',
  longitude_grade    DOUBLE             COMMENT 'Longitude do ponto de grade usado pela API',
  elevacao_m         DOUBLE             COMMENT 'Elevação do ponto de grade (m)',
  dq_temp_invertida  BOOLEAN   NOT NULL COMMENT 'Regra R3: true se temp_min_c > temp_max_c',
  dq_temp_fora_faixa BOOLEAN   NOT NULL COMMENT 'Regra R4: true se alguma temperatura é nula ou fora de [-10, 48] °C',
  versao             TIMESTAMP NOT NULL COMMENT 'Versão do registro = _ingerido_em da Bronze. MERGE só atualiza com versão maior.',
  arquivo_origem     STRING    NOT NULL COMMENT 'Arquivo do landing de onde veio a linha',
  atualizado_em      TIMESTAMP NOT NULL COMMENT 'Quando o MERGE gravou a linha'
)
COMMENT 'Silver: clima diário das 27 capitais. Grão: 1 linha por (uf, data).'
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {dq_tbl} (
  executado_em TIMESTAMP COMMENT 'Momento da execução',
  ano          INT       COMMENT 'Ano processado',
  regra        STRING    COMMENT 'Código da regra',
  descricao    STRING    COMMENT 'O que a regra verifica',
  violacoes    BIGINT    COMMENT 'Linhas que violaram a regra',
  acao         STRING    COMMENT 'FALHA, REMOVE ou FLAG'
)
COMMENT 'Histórico das regras de qualidade aplicadas na Silver'
""")

# COMMAND ----------

# MAGIC %md ## 2. Explodir e tipar

# COMMAND ----------

bronze = spark.table(bronze_tbl).where(F.col("_ano") == ano)
n_arquivos = bronze.count()

explodido = (
    bronze
    .select("*", F.posexplode("daily.time").alias("pos", "data_str"))
    .select(
        F.col("_uf").alias("uf"),
        F.to_date("data_str").alias("data"),
        F.expr("daily.weather_code[pos]").cast("int").alias("codigo_tempo"),
        F.expr("daily.temperature_2m_max[pos]").alias("temp_max_c"),
        F.expr("daily.temperature_2m_min[pos]").alias("temp_min_c"),
        F.expr("daily.precipitation_sum[pos]").alias("precipitacao_mm"),
        F.expr("daily.precipitation_hours[pos]").alias("horas_precipitacao"),
        F.expr("daily.wind_speed_10m_max[pos]").alias("vento_max_kmh"),
        F.col("latitude").alias("latitude_grade"),
        F.col("longitude").alias("longitude_grade"),
        F.col("elevation").alias("elevacao_m"),
        F.col("_ingerido_em").alias("versao"),
        F.col("_arquivo").alias("arquivo_origem"),
    )
)
n_explodido = explodido.count()

# Perfil dos dados reais: é daqui que saem as faixas das regras de qualidade.
display(explodido.select(
    F.count("*").alias("linhas"),
    F.sum(F.col("data").isNull().cast("int")).alias("data_nula"),
    F.min("temp_min_c").alias("menor_temp_min"), F.max("temp_max_c").alias("maior_temp_max"),
    F.sum(F.col("temp_max_c").isNull().cast("int")).alias("temp_max_nula"),
    F.min("precipitacao_mm").alias("menor_precip"), F.max("precipitacao_mm").alias("maior_precip"),
    F.sum(F.col("precipitacao_mm").isNull().cast("int")).alias("precip_nula"),
    F.max("vento_max_kmh").alias("maior_vento"),
))

# COMMAND ----------

# MAGIC %md ## 3. Deduplicar versões e aplicar o escopo

# COMMAND ----------

# Várias extrações do mesmo ano geram a mesma (uf, data) mais de uma vez: fica a versão mais nova.
w = Window.partitionBy("uf", "data").orderBy(F.col("versao").desc(), F.col("arquivo_origem").desc())
dedup = explodido.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")
n_dedup = dedup.count()

capitais_df = spark.createDataFrame(
    [(uf, c[0], c[3]) for uf, c in CAPITAIS.items()], "uf string, cidade string, regiao string")

escopo = (dedup
          .where(F.year("data") == ano)
          .join(capitais_df, "uf", "inner"))
n_escopo = escopo.count()

print(f"Arquivos na Bronze ({ano}):        {n_arquivos}")
print(f"Linhas após explodir os arrays:   {n_explodido}")
print(f"Após manter só a versão mais nova: {n_dedup}  (removidas {n_explodido - n_dedup} versões antigas)")
print(f"Após escopo (ano {ano}, 27 capitais): {n_escopo}  (fora do escopo: {n_dedup - n_escopo})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Qualidade de dados
# MAGIC
# MAGIC | Regra | Verificação | Ação |
# MAGIC |---|---|---|
# MAGIC | R1 | chave `(uf, data)` não nula | **FALHA** o Job: sem chave não há MERGE possível |
# MAGIC | R2 | `precipitacao_mm` não nula e entre 0 e 500 mm/dia (o recorde brasileiro de chuva em 24 h fica bem abaixo de 500 mm) | **REMOVE** da Silver: a Gold soma chuva, e um valor impossível distorceria o ranking |
# MAGIC | R3 | `temp_min_c <= temp_max_c` | **FLAG** (`dq_temp_invertida`): a linha segue, e a chuva do dia continua válida |
# MAGIC | R4 | temperaturas não nulas e entre -10 e 48 °C (faixa plausível para capitais brasileiras) | **FLAG** (`dq_temp_fora_faixa`) |
# MAGIC | R5 | `data` não está no futuro | **REMOVE** da Silver |

# COMMAND ----------

com_flags = (escopo
    .withColumn("dq_temp_invertida",
                F.coalesce(F.col("temp_min_c") > F.col("temp_max_c"), F.lit(False)))
    .withColumn("dq_temp_fora_faixa",
                F.col("temp_max_c").isNull() | F.col("temp_min_c").isNull()
                | ~F.col("temp_max_c").between(-10, 48) | ~F.col("temp_min_c").between(-10, 48))
    .withColumn("dq_temp_fora_faixa", F.coalesce("dq_temp_fora_faixa", F.lit(True)))
)

r1 = com_flags.where(F.col("uf").isNull() | F.col("data").isNull()).count()
r2_cond = F.col("precipitacao_mm").isNull() | ~F.col("precipitacao_mm").between(0, 500)
r2 = com_flags.where(r2_cond).count()
r3 = com_flags.where("dq_temp_invertida").count()
r4 = com_flags.where("dq_temp_fora_faixa").count()
r5_cond = F.col("data") > F.current_date()
r5 = com_flags.where(r5_cond).count()

resultados = [
    ("R1", "chave (uf, data) não nula", r1, "FALHA"),
    ("R2", "precipitação não nula e entre 0 e 500 mm", r2, "REMOVE"),
    ("R3", "temp_min <= temp_max", r3, "FLAG"),
    ("R4", "temperaturas não nulas e entre -10 e 48 °C", r4, "FLAG"),
    ("R5", "data não está no futuro", r5, "REMOVE"),
]
dq_df = (spark.createDataFrame(resultados, "regra string, descricao string, violacoes bigint, acao string")
         .select(F.current_timestamp().alias("executado_em"), F.lit(ano).alias("ano"), "*"))
dq_df.write.mode("append").saveAsTable(dq_tbl)
display(dq_df)

if r1 > 0:
    raise ValueError(f"R1 violada: {r1} linha(s) sem chave. Job interrompido.")

final = com_flags.where(~r2_cond & ~r5_cond).withColumn("atualizado_em", F.current_timestamp())
colunas = [c.name for c in spark.table(silver_tbl).schema]
final = final.select(*colunas)
n_final = final.count()
print(f"Linhas que vão para o MERGE: {n_final} (removidas por R2/R5: {n_escopo - n_final})")

# COMMAND ----------

# MAGIC %md ## 5. MERGE por chave com condição de versão

# COMMAND ----------

final.createOrReplaceTempView("origem_silver")

sql_merge = f"""
MERGE INTO {silver_tbl} AS d
USING origem_silver AS o
  ON d.uf = o.uf AND d.data = o.data
WHEN MATCHED AND o.versao > d.versao THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
"""

m1 = spark.sql(sql_merge).collect()[0].asDict()
print("1º MERGE:", m1)

# Prova de idempotência: mesmo MERGE, mesma origem -> nada muda.
m2 = spark.sql(sql_merge).collect()[0].asDict()
print("2º MERGE:", m2)
assert m2["num_affected_rows"] == 0, f"MERGE não é idempotente: {m2}"
print("OK: 2º MERGE afetou 0 linhas")

# COMMAND ----------

# MAGIC %md ## 6. Checagem Silver x Bronze

# COMMAND ----------

n_silver = spark.table(silver_tbl).where(F.year("data") == ano).count()
print(f"Bronze explodida e filtrada (após escopo e regras): {n_final} | Silver ({ano}): {n_silver}")
assert n_silver == n_final, "Silver não bate com a Bronze filtrada"

por_uf = spark.table(silver_tbl).where(F.year("data") == ano).groupBy("uf").count()
print(f"Capitais na Silver: {por_uf.count()} (esperado 27)")
display(por_uf.orderBy("uf"))
