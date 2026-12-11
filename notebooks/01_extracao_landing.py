# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Extração API → landing
# MAGIC
# MAGIC **Fatia = UF** (widget `uf`). Uma chamada por capital traz o ano inteiro de dados diários.
# MAGIC
# MAGIC - Destino: `/Volumes/<catalog>/bronze/landing/open_meteo/<UF>/<ano>/clima_<UF>_<ano>_extraido_<data>.json`
# MAGIC - O nome do arquivo leva a data da extração. Rodar de novo no mesmo dia sobrescreve o mesmo arquivo,
# MAGIC   e o Auto Loader não o lê de novo, então a Bronze não duplica. Uma extração em outro dia gera um arquivo novo,
# MAGIC   que entra como nova **versão** dos mesmos dias (a Open-Meteo revisa a reanálise ERA5 nos dias recentes).
# MAGIC - **Checagem do landing:** a API não tem endpoint de contagem. O total esperado é o número de dias
# MAGIC   do intervalo pedido (`fim - início + 1`). Conferimos que `daily.time` tem exatamente esse tamanho, que todas
# MAGIC   as variáveis têm o mesmo tamanho e que o primeiro e o último dia batem com o pedido.
# MAGIC - API sem chave: não há segredo a guardar.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

import json, os, time
from datetime import date, timedelta
import requests

dbutils.widgets.text("catalog", "clima_brasil")
dbutils.widgets.text("ano", "2025")
dbutils.widgets.text("uf", "SP")

catalog = dbutils.widgets.get("catalog")
ano = dbutils.widgets.get("ano")
uf = dbutils.widgets.get("uf").strip().upper()

if uf not in CAPITAIS:
    raise ValueError(f"UF inválida: {uf!r}. Use uma de {sorted(CAPITAIS)}")

cidade, lat, lon, regiao = CAPITAIS[uf]

inicio = date(int(ano), 1, 1)
fim = date(int(ano), 12, 31)
# A reanálise tem ~5 dias de atraso: não pedimos dias que ainda não existem.
limite = date.today() - timedelta(days=6)
if fim > limite:
    fim = limite
if fim < inicio:
    raise ValueError(f"Ano {ano} ainda não tem dados disponíveis")

print(f"Fatia: {uf} ({cidade}) | {inicio} a {fim}")

# COMMAND ----------

params = {
    "latitude": lat,
    "longitude": lon,
    "start_date": inicio.isoformat(),
    "end_date": fim.isoformat(),
    "daily": ",".join(VARIAVEIS_DIARIAS),
    "timezone": "auto",  # o "dia" é o dia no fuso local de cada capital
}


def chamar_api(params, tentativas=5):
    for i in range(tentativas):
        resp = requests.get(API_URL, params=params, timeout=60)
        if resp.status_code == 429 or resp.status_code >= 500:
            espera = 2 ** i * 5
            print(f"HTTP {resp.status_code}, nova tentativa em {espera}s")
            time.sleep(espera)
            continue
        resp.raise_for_status()
        return resp
    raise RuntimeError(f"API falhou após {tentativas} tentativas")


resposta = chamar_api(params)
payload = resposta.json()
if payload.get("error"):
    raise RuntimeError(f"Erro da API: {payload.get('reason')}")

# COMMAND ----------

# MAGIC %md ### Checagem: recebido x esperado

# COMMAND ----------

esperado = (fim - inicio).days + 1
diario = payload["daily"]
recebido = len(diario["time"])

tamanhos = {v: len(diario[v]) for v in VARIAVEIS_DIARIAS}
print(f"Esperado: {esperado} dias | Recebido: {recebido} dias")
print("Tamanho de cada variável:", tamanhos)

assert recebido == esperado, f"{uf}: esperava {esperado} dias, recebeu {recebido}"
assert all(n == recebido for n in tamanhos.values()), f"{uf}: variáveis com tamanhos diferentes: {tamanhos}"
assert diario["time"][0] == inicio.isoformat(), f"{uf}: primeiro dia {diario['time'][0]} != {inicio}"
assert diario["time"][-1] == fim.isoformat(), f"{uf}: último dia {diario['time'][-1]} != {fim}"
print("OK: landing completo para a fatia")

# COMMAND ----------

pasta = caminho_fatia(catalog, uf, ano)
os.makedirs(pasta, exist_ok=True)
arquivo = f"{pasta}/clima_{uf}_{ano}_extraido_{date.today().isoformat()}.json"

# Grava os bytes exatamente como vieram da API (sem re-serializar o JSON).
# Só chega aqui se a checagem acima passou: com divergência, nada é gravado no landing.
with open(arquivo, "wb") as f:
    f.write(resposta.content)

print(f"Gravado: {arquivo}")
display(dbutils.fs.ls(pasta))

dbutils.notebook.exit(json.dumps({"uf": uf, "esperado": esperado, "recebido": recebido, "arquivo": arquivo}))
