# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Silver → Gold
# MAGIC
# MAGIC **Pergunta de negócio:** em 2025, quais capitais brasileiras concentraram mais chuva e dias de chuva forte,
# MAGIC e como chuva e calor variaram mês a mês em cada região? Uso pensado: planejamento de defesa civil
# MAGIC e de operações sensíveis ao clima (obras, eventos, logística).
# MAGIC
# MAGIC Definições (decisões documentadas no README):
# MAGIC - **dia com chuva:** `precipitacao_mm >= 1`
# MAGIC - **dia de chuva forte:** `precipitacao_mm >= 50`
# MAGIC - **dia de calor extremo:** `temp_max_c >= 35`
# MAGIC
# MAGIC As duas tabelas usam `CREATE OR REPLACE`, ou seja, são recalculadas inteiras a partir da Silver a cada execução,
# MAGIC e terminam com uma checagem de soma contra a Silver.

# COMMAND ----------

from pyspark.sql import functions as F


def comentar_colunas(tabela, comentarios):
    """CTAS não aceita COMMENT por coluna aqui: aplica depois, coluna a coluna."""
    for coluna, texto in comentarios.items():
        texto = texto.replace("'", "\\'")
        spark.sql(f"ALTER TABLE {tabela} ALTER COLUMN {coluna} COMMENT '{texto}'")


dbutils.widgets.text("catalog", "clima_brasil")
dbutils.widgets.text("ano", "2025")
catalog = dbutils.widgets.get("catalog")
ano = int(dbutils.widgets.get("ano"))

silver = f"{catalog}.silver.clima_diario"
g1 = f"{catalog}.gold.chuva_calor_por_capital"
g2 = f"{catalog}.gold.clima_mensal_por_regiao"

# COMMAND ----------

# MAGIC %md ## Gold 1: ranking de chuva e calor por capital no ano

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {g1}
COMMENT 'Gold: chuva e calor por capital no ano. Responde: quais capitais concentraram mais chuva forte e calor?'
AS
SELECT
  {ano} AS ano, uf, cidade, regiao,
  COUNT(*)                                   AS dias_com_dados,
  SUM(precipitacao_mm)                       AS precipitacao_total_mm,
  COUNT_IF(precipitacao_mm >= 1)             AS dias_com_chuva,
  COUNT_IF(precipitacao_mm >= 50)            AS dias_chuva_forte,
  MAX(precipitacao_mm)                       AS maior_chuva_dia_mm,
  COUNT_IF(temp_max_c >= 35)                 AS dias_calor_extremo,
  MAX(temp_max_c)                            AS temp_max_ano_c,
  RANK() OVER (ORDER BY SUM(precipitacao_mm) DESC) AS ranking_chuva
FROM {silver}
WHERE YEAR(data) = {ano}
GROUP BY uf, cidade, regiao
""")

COMENTARIOS_G1 = {
    "ano": "Ano analisado",
    "uf": "UF da capital",
    "cidade": "Capital",
    "regiao": "Região do IBGE",
    "dias_com_dados": "Dias da capital na Silver",
    "precipitacao_total_mm": "Soma da precipitação diária no ano (mm)",
    "dias_com_chuva": "Dias com precipitação >= 1 mm",
    "dias_chuva_forte": "Dias com precipitação >= 50 mm",
    "maior_chuva_dia_mm": "Maior precipitação em um único dia (mm)",
    "dias_calor_extremo": "Dias com temperatura máxima >= 35 °C",
    "temp_max_ano_c": "Maior temperatura máxima do ano (°C)",
    "ranking_chuva": "1 = capital com mais chuva acumulada no ano",
}
comentar_colunas(g1, COMENTARIOS_G1)

display(spark.table(g1).orderBy("ranking_chuva"))

# COMMAND ----------

# MAGIC %md ## Gold 2: clima mês a mês por região

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {g2}
COMMENT 'Gold: chuva e temperatura mensal por região. Responde: como chuva e calor variaram ao longo do ano em cada região?'
AS
SELECT
  regiao,
  CAST(DATE_TRUNC('MONTH', data) AS DATE)                   AS mes,
  COUNT(DISTINCT uf)                                        AS capitais,
  COUNT(*)                                                  AS registros,
  SUM(precipitacao_mm)                                      AS precipitacao_total_mm,
  SUM(precipitacao_mm) / COUNT(DISTINCT uf)                 AS precipitacao_media_capital_mm,
  AVG(CASE WHEN NOT dq_temp_fora_faixa THEN temp_max_c END) AS temp_max_media_c,
  AVG(CASE WHEN NOT dq_temp_fora_faixa THEN temp_min_c END) AS temp_min_media_c,
  COUNT_IF(precipitacao_mm >= 50)                           AS dias_chuva_forte,
  COUNT_IF(temp_max_c >= 35)                                AS dias_calor_extremo
FROM {silver}
WHERE YEAR(data) = {ano}
GROUP BY regiao, DATE_TRUNC('MONTH', data)
""")

COMENTARIOS_G2 = {
    "regiao": "Região do IBGE",
    "mes": "Primeiro dia do mês",
    "capitais": "Capitais da região com dados no mês",
    "registros": "Linhas (capital x dia) da Silver somadas no mês",
    "precipitacao_total_mm": "Soma da precipitação de todas as capitais da região no mês (mm)",
    "precipitacao_media_capital_mm": "precipitacao_total_mm / capitais: chuva média de uma capital da região no mês",
    "temp_max_media_c": "Média das máximas diárias (°C), ignorando linhas com dq_temp_fora_faixa",
    "temp_min_media_c": "Média das mínimas diárias (°C), ignorando linhas com dq_temp_fora_faixa",
    "dias_chuva_forte": "Soma de (capital x dia) com precipitação >= 50 mm",
    "dias_calor_extremo": "Soma de (capital x dia) com máxima >= 35 °C",
}
comentar_colunas(g2, COMENTARIOS_G2)

display(spark.table(g2).orderBy("regiao", "mes"))

# COMMAND ----------

# MAGIC %md ## Checagem de soma: Gold x Silver

# COMMAND ----------

s = (spark.table(silver).where(F.year("data") == ano)
     .agg(F.count("*").alias("linhas"),
          F.sum("precipitacao_mm").alias("chuva"),
          F.count_if(F.col("precipitacao_mm") >= 50).alias("chuva_forte"),
          F.count_if(F.col("temp_max_c") >= 35).alias("calor"))
     .first())

a = spark.table(g1).agg(F.sum("dias_com_dados").alias("linhas"), F.sum("precipitacao_total_mm").alias("chuva"),
                        F.sum("dias_chuva_forte").alias("chuva_forte"), F.sum("dias_calor_extremo").alias("calor")).first()
b = spark.table(g2).agg(F.sum("registros").alias("linhas"), F.sum("precipitacao_total_mm").alias("chuva"),
                        F.sum("dias_chuva_forte").alias("chuva_forte"), F.sum("dias_calor_extremo").alias("calor")).first()

print(f"{'métrica':<12}{'Silver':>14}{'Gold 1':>14}{'Gold 2':>14}")
for k in ["linhas", "chuva", "chuva_forte", "calor"]:
    print(f"{k:<12}{s[k]:>14.1f}{a[k]:>14.1f}{b[k]:>14.1f}")

for k in ["linhas", "chuva_forte", "calor"]:
    assert s[k] == a[k] == b[k], f"Soma de {k} diverge entre Silver e Gold"
assert abs(s["chuva"] - a["chuva"]) < 0.01 and abs(s["chuva"] - b["chuva"]) < 0.01, "Soma de chuva diverge"
print("OK: Gold 1 e Gold 2 somam exatamente o que está na Silver")

# COMMAND ----------

# MAGIC %md ## Resposta

# COMMAND ----------

display(spark.sql(f"""
SELECT ranking_chuva, cidade, uf, regiao,
       ROUND(precipitacao_total_mm, 0) AS chuva_mm, dias_chuva_forte, dias_calor_extremo
FROM {g1} ORDER BY ranking_chuva LIMIT 10
"""))
