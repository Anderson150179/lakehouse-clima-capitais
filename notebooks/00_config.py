# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Configuração compartilhada
# MAGIC
# MAGIC Carregado pelos outros notebooks com `%run ./00_config`. Não cria nada: só define constantes.
# MAGIC
# MAGIC - `CAPITAIS`: as 27 capitais (fatia da API = sigla da UF), com coordenadas aproximadas do centro da cidade e região.
# MAGIC - `VARIAVEIS_DIARIAS`: variáveis pedidas ao endpoint diário da Open-Meteo.

# COMMAND ----------

API_URL = "https://archive-api.open-meteo.com/v1/archive"

VARIAVEIS_DIARIAS = [
    "weather_code",
    "temperature_2m_max",
    "temperature_2m_min",
    "precipitation_sum",
    "precipitation_hours",
    "wind_speed_10m_max",
]

# uf: (cidade, latitude, longitude, regiao)
CAPITAIS = {
    "AC": ("Rio Branco",     -9.97, -67.81, "Norte"),
    "AL": ("Maceió",         -9.67, -35.74, "Nordeste"),
    "AP": ("Macapá",          0.03, -51.07, "Norte"),
    "AM": ("Manaus",         -3.12, -60.02, "Norte"),
    "BA": ("Salvador",      -12.97, -38.50, "Nordeste"),
    "CE": ("Fortaleza",      -3.72, -38.54, "Nordeste"),
    "DF": ("Brasília",      -15.79, -47.88, "Centro-Oeste"),
    "ES": ("Vitória",       -20.32, -40.34, "Sudeste"),
    "GO": ("Goiânia",       -16.69, -49.26, "Centro-Oeste"),
    "MA": ("São Luís",       -2.53, -44.30, "Nordeste"),
    "MT": ("Cuiabá",        -15.60, -56.10, "Centro-Oeste"),
    "MS": ("Campo Grande",  -20.47, -54.62, "Centro-Oeste"),
    "MG": ("Belo Horizonte",-19.92, -43.94, "Sudeste"),
    "PA": ("Belém",          -1.46, -48.49, "Norte"),
    "PB": ("João Pessoa",    -7.12, -34.86, "Nordeste"),
    "PR": ("Curitiba",      -25.43, -49.27, "Sul"),
    "PE": ("Recife",         -8.05, -34.88, "Nordeste"),
    "PI": ("Teresina",       -5.09, -42.80, "Nordeste"),
    "RJ": ("Rio de Janeiro",-22.91, -43.17, "Sudeste"),
    "RN": ("Natal",          -5.79, -35.21, "Nordeste"),
    "RS": ("Porto Alegre",  -30.03, -51.23, "Sul"),
    "RO": ("Porto Velho",    -8.76, -63.90, "Norte"),
    "RR": ("Boa Vista",       2.82, -60.67, "Norte"),
    "SC": ("Florianópolis", -27.60, -48.55, "Sul"),
    "SP": ("São Paulo",     -23.55, -46.63, "Sudeste"),
    "SE": ("Aracaju",       -10.91, -37.07, "Nordeste"),
    "TO": ("Palmas",        -10.18, -48.33, "Norte"),
}


def caminho_landing(catalog: str) -> str:
    """Raiz do volume de landing."""
    return f"/Volumes/{catalog}/bronze/landing"


def caminho_fatia(catalog: str, uf: str, ano: str) -> str:
    """Pasta da fatia (UF + ano) no landing. Derivada só dos parâmetros."""
    return f"{caminho_landing(catalog)}/open_meteo/{uf}/{ano}"


TABELA_BRONZE = "bronze.open_meteo_clima_raw"
TABELA_SILVER = "silver.clima_diario"
TABELA_DQ = "silver.dq_resultados"
