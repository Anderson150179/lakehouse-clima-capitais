# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup do catálogo
# MAGIC
# MAGIC Cria (se não existirem) o catálogo do projeto, os schemas `bronze`, `silver` e `gold` e os volumes `landing` e `checkpoints`.
# MAGIC Se sua conta não permitir criar catálogo, use `catalog = workspace` no parâmetro do Job.
# MAGIC Tudo é `IF NOT EXISTS`: rodar de novo não muda nada.

# COMMAND ----------

dbutils.widgets.text("catalog", "clima_brasil")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------

spark.sql(f"""
  CREATE CATALOG IF NOT EXISTS {catalog}
  COMMENT 'Projeto final Lakehouse: clima diário das 27 capitais (Open-Meteo)'
""")

schemas = {
    "bronze": "Dados crus da API Open-Meteo, como chegaram, mais metadados de ingestão",
    "silver": "Clima diário limpo e tipado: 1 linha por capital por dia",
    "gold": "Tabelas que respondem à pergunta de negócio",
}
for schema, comentario in schemas.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema} COMMENT '{comentario}'")

spark.sql(f"""
  CREATE VOLUME IF NOT EXISTS {catalog}.bronze.landing
  COMMENT 'Arquivos JSON baixados da API, organizados em open_meteo/<UF>/<ano>/'
""")

spark.sql(f"""
  CREATE VOLUME IF NOT EXISTS {catalog}.bronze.checkpoints
  COMMENT 'Estado do Auto Loader (um checkpoint por fatia, nunca compartilhado)'
""")

display(spark.sql(f"SHOW SCHEMAS IN {catalog}"))
