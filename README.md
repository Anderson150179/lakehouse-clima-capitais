# Lakehouse do clima nas capitais brasileiras

Projeto final do curso **Lakehouse Sísmico em 4 Aulas**: pipeline API → landing → Bronze → Silver → Gold no
Databricks Free Edition, versionado em Git folder e orquestrado por um Job definido em `databricks.yml`.

## A API

[Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api), endpoint
`https://archive-api.open-meteo.com/v1/archive`.

- Sem chave, uso não comercial gratuito. Não há segredo neste repositório.
- Resposta em JSON: um objeto por local, com `daily.time` (lista de datas) e uma lista paralela por variável.
- Variáveis pedidas: `weather_code`, `temperature_2m_max`, `temperature_2m_min`, `precipitation_sum`,
  `precipitation_hours`, `wind_speed_10m_max`.
- Volume: 27 capitais × 365 dias ≈ 9,9 mil linhas na Silver, bem dentro da cota diária do Free Edition.
- Atenção: a reanálise ERA5 tem cerca de 5 dias de atraso e os dias recentes podem ser revisados.

## A pergunta de negócio

> Em 2025, quais capitais brasileiras concentraram mais chuva e dias de chuva forte, e como chuva e calor
> variaram mês a mês em cada região?

Uso pensado: priorizar capitais e meses de risco para defesa civil e para operações sensíveis ao clima
(obras, eventos, logística).

## Desenho das camadas

```
API Open-Meteo
   │  01_extracao_landing (widget uf: uma UF, lista ou TODAS)
   ▼
/Volumes/<catalog>/bronze/landing/open_meteo/<UF>/<ano>/clima_<UF>_<ano>_extraido_<data>.json
   │  02_bronze (Auto Loader, availableNow, um checkpoint por UF)
   ▼
<catalog>.bronze.open_meteo_clima_raw       1 linha por arquivo (resposta crua + metadados)
   │  03_silver (explode, tipa, deduplica, escopo, qualidade, MERGE)
   ▼
<catalog>.silver.clima_diario               1 linha por capital por dia
<catalog>.silver.dq_resultados              histórico das regras de qualidade
   │  04_gold (CREATE OR REPLACE + checagem de soma)
   ▼
<catalog>.gold.chuva_calor_por_capital      ranking anual por capital
<catalog>.gold.clima_mensal_por_regiao      mês a mês por região
```

| Notebook | O que faz | Checagem |
|---|---|---|
| `00_config` | constantes: 27 capitais (UF, coordenadas, região), variáveis, caminhos | — |
| `00_setup` | catálogo, schemas `bronze`/`silver`/`gold`, volumes `landing` e `checkpoints` (tudo `IF NOT EXISTS`) | — |
| `01_extracao_landing` | chama a API para uma UF e grava o JSON no landing | dias recebidos = dias do intervalo pedido; todas as variáveis com o mesmo tamanho; primeiro e último dia corretos |
| `02_bronze` | Auto Loader da pasta da fatia para a Bronze | nº de arquivos no landing = nº de arquivos na Bronze; nenhum arquivo ingerido duas vezes |
| `03_silver` | contrato, qualidade, MERGE | 2º MERGE afeta 0 linhas; Silver = Bronze explodida após escopo e regras; 27 capitais |
| `04_gold` | duas tabelas Gold | linhas, chuva, dias de chuva forte e dias de calor somam igual à Silver nas duas tabelas |

## Decisões

**Fatia (parâmetro da Bronze): UF.** É o recorte natural da API, já que cada chamada é feita para uma coordenada.
Uma chamada por capital traz o ano inteiro (365 dias), então são 27 chamadas por execução. O widget `uf` define a
pasta do landing, o checkpoint do Auto Loader e o valor da coluna `_uf`. A tabela Bronze é uma só para todas as fatias.
O widget aceita uma UF, uma lista (`SP,RJ`) ou `TODAS`. A primeira versão do Job usava `for_each` com uma task por UF
(27 na extração + 27 na Bronze), mas no Free Edition as tasks travavam depois de 15 a 19 iterações. Por isso o Job
passa `uf = TODAS` e cada notebook percorre as fatias em sequência, com 3 s entre chamadas à API.

**Total para conferência.** A Open-Meteo não tem endpoint `/count`. O total esperado é calculado pelo próprio pedido:
`fim - início + 1` dias. A extração falha se a resposta tiver outro tamanho.

**Grão da Silver:** 1 linha por capital (`uf`) por dia (`data`), com o dia no fuso local da capital (`timezone=auto`).

**Chave do MERGE:** `(uf, data)`. A API não tem id por registro, mas a coordenada de cada UF é fixa em `00_config`,
então local + dia identifica o registro de forma estável.

**Versão:** a API não tem campo de "última atualização". O critério escolhido é `_ingerido_em`, o momento em que o
arquivo entrou na Bronze. O nome do arquivo leva a data da extração. Assim, rodar de novo no mesmo dia sobrescreve
o mesmo arquivo, que o Auto Loader não relê (sem duplicata). Uma extração em outro dia gera um arquivo novo, cuja
versão é maior e substitui os dados antigos, o que faz sentido porque a ERA5 revisa os dias recentes.
O MERGE só atualiza com `origem.versao > destino.versao`. Por isso a segunda execução afeta 0 linhas.

**Escopo:** só dias do ano do parâmetro `ano` (2025) e só as 27 capitais. As contagens de cada etapa (arquivos,
linhas explodidas, após deduplicação, após escopo, após regras) são impressas no `03_silver`.

**Qualidade (Silver):**

| Regra | Verificação | Ação | Motivo |
|---|---|---|---|
| R1 | chave `(uf, data)` não nula | FALHA o Job | sem chave não há MERGE |
| R2 | precipitação não nula e entre 0 e 500 mm/dia | REMOVE da Silver | a Gold soma chuva; um valor impossível distorce o ranking |
| R3 | `temp_min_c <= temp_max_c` | FLAG `dq_temp_invertida` | a chuva do dia segue válida |
| R4 | temperaturas não nulas e entre -10 e 48 °C | FLAG `dq_temp_fora_faixa` | faixa plausível para capitais brasileiras; a Gold ignora essas linhas nas médias de temperatura |
| R5 | `data` não está no futuro | REMOVE da Silver | proteção contra datas erradas |

As faixas foram conferidas com o perfil dos dados reais (célula de perfil no `03_silver`: mínimos, máximos e nulos).
O resultado de cada execução fica em `silver.dq_resultados`.

**Limiares da Gold:** dia com chuva = precipitação ≥ 1 mm; chuva forte = ≥ 50 mm; calor extremo = máxima ≥ 35 °C.

## Como rodar

1. No Databricks Free Edition: **Workspace → Create → Git folder** com a URL deste repositório.
2. Rodar o Job pelo bundle: na Git folder, abrir `databricks.yml` → **Deploy** (target `dev`) → **Run** no Job
   `pipeline-clima-capitais`.
3. Parâmetros do Job: `catalog` (padrão `clima_brasil`) e `ano` (padrão `2025`).
   Parâmetro de task: `uf` (`TODAS` no Job; pode ser uma UF ou lista para reprocessar só algumas fatias).

Também dá para rodar notebook a notebook, na ordem `00_setup` → `01` → `02` → `03` → `04`, usando os widgets.

## Fonte dos dados

Open-Meteo (dados de reanálise ERA5/Copernicus), licença CC BY 4.0. Uso não comercial.
