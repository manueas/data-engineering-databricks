# Gov-BR Convênios Pipeline — Engenharia de Dados (Python + Spark SQL + Databricks)

Pipeline resiliente, auditável e idempotente de Engenharia de Dados em arquitetura **Medallion (Landing → Bronze → Silver → Gold Staging → WAP/DQ → Gold Publicada)** para análise da distribuição, execução financeira, equidade *per capita*, cofinanciamento (contrapartida), contexto inflacionário regional (IPCA), erosão inflacionária de saldos pendentes e paridade cambial (Dólar PTAX) dos **Convênios Federais do Brasil**.

> **Execução Híbrida:** O mesmo código-fonte em `src/` e `sql/` executa localmente via `./run.sh` (**PySpark 3.5.3 + Parquet/Snappy**) e no **Databricks Lakehouse** (**Unity Catalog Volumes + Delta Tables com `COMMENT ON TABLE` + Notebooks Modulares `00`–`05` + Databricks Workflow**).

---

## 1. Problema de Negócio

> *"Como os recursos federais via convênios estão sendo distribuídos e efetivamente liberados pelas regiões e estados do Brasil em relação ao tamanho de sua população, à inflação regional (IPCA) e ao câmbio (Dólar PTAX), e onde existem gargalos de execução ou concentração de convenentes?"*

A camada Gold entrega **3 Data Products analíticos** particionados por `ano/mes` em **Parquet + Snappy** (1 arquivo compacto por partição) e Delta Tables no Unity Catalog:

| Tabela Gold | Grão | Papel Analítico | Regras DQ (WAP) |
| :--- | :--- | :--- | :---: |
| **`convenios_enriquecidos`** *(OBT)* | `id_convenio` | Fato detalhada enriquecida (IBGE + BCB + contrapartida + alerta de execução parada + erosão inflacionária + Window Functions de recorrência). | **21/21** |
| **`mart_equidade_regional_uf`** *(Data Mart)* | `(ano_mes, sigla_uf)` | Indicadores pré-agregados de equidade *per capita*, execução ponderada, contrapartida, IPCA e câmbio — pronto para BI sem risco de somar `populacao_uf` duplicada. | **11/11** |
| **`mart_gargalos_execucao_orgao`** *(Data Mart)* | `(ano_mes, orgao_maximo, tipo_instrumento, situacao)` | Diagnóstico executivo de saldo represado, convênios parados, duração média e erosão inflacionária mensal por ministério e instrumento jurídico. | **8/8** |

Todos acompanhados por relatórios de auditoria em JSON e CSV em [`output/reports/`](output/reports/) (**40/40 regras aprovadas**).

---

## 2. Principais Achados de Negócio (Janela 2025 Q1 — Dados Reais)

- **Visão Executiva:** **193 convênios** | **176 convenentes únicos** | **25 UFs** | **R\$ 410,36M** conveniados (**US\$ 68,40M**) | **R\$ 344,86M** liberados (**US\$ 57,27M**) | **Taxa de execução geral ponderada: 84,04%**.
- **Cofinanciamento Local:** **R\$ 35,03M** em contrapartida estadual/municipal (destaque para GO com R\$ 18,16M e BA com R\$ 10,83M).
- **Cobertura Macroeconômica 100%:** **75,13%** (145) cobertos por `REGIONAL_UF` e **24,87%** (48) por `NACIONAL_FALLBACK` (`0` indisponíveis); **100%** com Dólar PTAX mensal.
- **Gargalo & Erosão Inflacionária:** Os **R\$ 65,50M pendentes** sofrem erosão inflacionária estimada de **R\$ 450,70 mil/mês** — sendo **R\$ 335,54 mil/mês (74,5%)** e **26 dos 33 convênios parados (78,8%)** concentrados no **Ministério das Cidades**.
- **Instrumentos Jurídicos:** **100% dos 33 convênios parados** (`R\$ 34,43M`, `0,00%` liberado) estão classificados como `tipo_instrumento = 'Não se aplica'`, enquanto `CONVENIO` (`96,26%`), `TERMO DE COMPROMISSO` (`96,20%`) e `CONTRATO DE REPASSE` (`99,31%`) superam 96% de execução.
- **Concentração & Equidade *Per Capita*:** Os **5 maiores convenentes** concentram **54,33%** do valor nacional (R\$ 222,93M). Em *per capita*, **AP (R\$ 29,15/hab.)**, **DF (R\$ 19,10/hab.)** e **GO (R\$ 7,34/hab.)** lideram; em volume absoluto, **SP (R\$ 87,10M)** lidera com apenas **R\$ 1,96/hab.**.

---

## 3. Arquitetura do Pipeline (Medallion + Write-Audit-Publish)

```text
[CGU Convênios]  [IBGE Localidades/Pop/IPCA]  [BCB Dólar PTAX]
       \                      |                      /
        v                     v                     v
   ResilientHTTPClient (RateLimiter + Retry + Exponential Backoff + Jitter)
                              |
                              v
          [1] LANDING (5 JSONs brutos — data/landing ou UC Volume)
              + detecção automática de _corrupt_record
                              |
                              v
          [2] BRONZE (5 tabelas — Delta / Parquet + _ingested_at_utc, _source)
                              |
                              v
          [3] SILVER (4 tabelas via Spark SQL em sql/silver/*.sql)
              • Desaninhamento multinível (3–4 níveis): STRUCT, ARRAY, MAP
              • Triplo LATERAL VIEW EXPLODE + FROM_JSON(TO_JSON(...), 'MAP<STRING,STRING>')
              • Padronização de datas (ISO + BR), NULLIF(TRIM(...), ''), dedup determinística
              • Logs de reconciliação Bronze -> Silver e compactação anti-small-files
                              |
                              v
          [4] GOLD STAGING (3 tabelas via Spark SQL em sql/gold/*.sql)
              • 01_convenios_enriquecidos (OBT com contrapartida, alerta parada, erosão IPCA)
              • 02_mart_equidade_regional_uf (grão ano_mes + sigla_uf)
              • 03_mart_gargalos_execucao_orgao (grão ano_mes + orgao + instrumento + situacao)
                              |
                              v
          [5] DATA QUALITY GATE (WAP — DataQualityEngine: 40 regras)
              • Schema, Null Ratio, Unicidade, Intervalos, Domínio (27 UFs e IPCA)
              • Exporta 6 relatórios (JSON + CSV) ANTES do Fail-Fast (DataQualityError)
                              | (somente se 100% das regras CRITICAL passarem)
                              v
          [6] PUBLICAÇÃO GOLD (UC Delta Tables + COMMENT ON TABLE + output/gold/ Parquet/Snappy)
              • Particionado por ano/mes com partitionOverwriteMode=dynamic (1 arquivo/partição)
```

---

## 4. Documentação das APIs Consumidas (3 Domínios Distintos)

| Domínio | API / Endpoint | Autenticação | Parâmetros & Limites | Papel & Tratamento Defensivo |
| :--- | :--- | :--- | :--- | :--- |
| **Finanças Públicas** | **Portal da Transparência (CGU)**<br>`GET https://api.portaldatransparencia.gov.br/api-de-dados/convenios` | Header `chave-api-dados` via `.env` | `dataInicial`, `dataFinal` (`DD/MM/YYYY`), `pagina`; limite de **1 mês por consulta** e rate-limit controlado (`TRANSPARENCIA_RATE_LIMIT_PER_MIN`). | Tabela Fato (JSON aninhado 3–4 níveis). Fatiamento mensal automático (`build_monthly_windows`), alinhamento temporal via `dataReferencia`, detecção da inversão `uf.sigla` ↔ `uf.nome`, parsing dual de datas e alerta de truncamento por `MAX_PAGINAS_CONVENIOS`. |
| **Geografia, Demografia & Inflação** | **IBGE Localidades & SIDRA**<br>• `/api/v1/localidades/municipios`<br>• `/api/v3/agregados/4714/periodos/2022/variaveis/93`<br>• `/api/v3/agregados/7060/periodos/{YYYYMM}/variaveis/63` | Pública (aberta) | `localidades=N3[all]` (População Censo 2022); `localidades=N1[all]\|N7[all]\|N6[all]` e `classificacao=315[7169]` (IPCA). Chunking automático a cada 12 períodos. | Dimensão geodemográfica (5.571 municípios + população por UF) e IPCA mensal. Arrays multinível desaninhados via triplo `LATERAL VIEW EXPLODE` + `FROM_JSON(TO_JSON(...), 'MAP<STRING, STRING>')`; tratamento de `'...'`/`'-'`; *fallback* `REGIONAL_UF` → `NACIONAL_FALLBACK`. |
| **Macroeconomia / Câmbio** | **Banco Central (BCB — SGS Série 1)**<br>`GET https://api.bcb.gov.br/dados/serie/bcdata.sgs.1/dados` | Pública (aberta) | `formato=json`, `dataInicial`, `dataFinal` (`DD/MM/YYYY`). | Série diária do Dólar PTAX (venda) agregada mensalmente (`AVG`, `MIN`, `MAX`, dias úteis) para conversão em `USD`. Validação explícita de payload `list` e filtro pós-cast. |

---

## 5. Pré-requisitos e Variáveis de Ambiente

### Pré-requisitos (Execução Local)
- **Python 3.12** (testado com `3.12.10`)
- **Java JDK 17** (necessário para o motor local do PySpark)
- Chave gratuita da API do Portal da Transparência ([portaldatransparencia.gov.br/api-de-dados/cadastrar-email](https://portaldatransparencia.gov.br/api-de-dados/cadastrar-email))

### Variáveis de Ambiente (`.env`)
Copie [`.env.example`](.env.example) para `.env` e preencha sua chave (`.env` está no `.gitignore` e nunca é versionado):

| Variável | Obrigatória | Padrão | Descrição |
| :--- | :---: | :--- | :--- |
| `TRANSPARENCIA_API_KEY` | Sim (Bronze) | — | Chave de autenticação da API da CGU (header `chave-api-dados`). |
| `DATA_INICIO` | Não | `01/01/2025` | Data inicial da janela de extração (`DD/MM/YYYY`). |
| `DATA_FIM` | Não | `31/03/2025` | Data final da janela de extração (`DD/MM/YYYY`, validada `>= DATA_INICIO`). |
| `MAX_PAGINAS_CONVENIOS` | Não | `10` | Limite máximo de páginas coletadas por janela mensal da CGU (`>= 1`). |
| `HTTP_TIMEOUT_SECONDS` | Não | `30` | Timeout (segundos) por requisição HTTP (`>= 1`). |
| `HTTP_MAX_RETRIES` | Não | `4` | Quantidade máxima de retentativas em falhas transitórias/rede (`>= 0`). |
| `HTTP_BACKOFF_FACTOR` | Não | `1.5` | Fator base do backoff exponencial (com jitter de 20% em produção). |
| `TRANSPARENCIA_RATE_LIMIT_PER_MIN` | Não | `60` | Limite máximo de chamadas por minuto à API da CGU (`>= 1`). |
| `EXECUTION_ENV` | Não | `local` | Ambiente de execução: `local` (PySpark/Parquet) ou `databricks` (Unity Catalog/Delta). |
| `DATABRICKS_CATALOG` | Não | `workspace` | Catálogo do Unity Catalog usado quando `EXECUTION_ENV=databricks`. |
| `DATABRICKS_SCHEMA_LANDING` | Não | `landing` | Schema do Volume `raw_apis` (JSONs brutos de entrada) no Unity Catalog. |
| `DATABRICKS_SCHEMA_BRONZE` | Não | `bronze` | Schema das Delta Tables Bronze. |
| `DATABRICKS_SCHEMA_SILVER` | Não | `silver` | Schema das Delta Tables Silver. |
| `DATABRICKS_SCHEMA_GOLD` | Não | `gold` | Schema das Delta Tables Gold (staging/publicadas) e do Volume `output` (Parquet + relatórios DQ). |
| `OUTPUT_DIR` | Não | `output` | Diretório local de saída dos datasets Parquet e dos relatórios de qualidade. |

---

## 6. Como Executar

### Opção A — Execução Local Ponta a Ponta (`./run.sh`)

```bash
# 1. Crie e ative o ambiente virtual (Python 3.12)
python3.12 -m venv .venv
source .venv/bin/activate

# 2. Instale as dependências pinadas
pip install -r requirements.txt

# 3. Configure sua chave de API
cp .env.example .env
# Edite .env e informe TRANSPARENCIA_API_KEY=<sua_chave>

# 4. Execute os pré-checks + Quality Gate (25 testes pytest) + pipeline completo
./run.sh
```

Execução granular por etapa via CLI:

```bash
python -m src.main --step bronze   # Extração APIs -> Landing JSON -> Bronze
python -m src.main --step silver   # Bronze -> Silver (Spark SQL + reconciliação)
python -m src.main --step gold     # Silver -> Gold Staging (OBT + 2 Data Marts)
python -m src.main --step quality  # Data Quality Gate (40 regras WAP) -> Publicação Gold -> Parquet
python -m src.main --step all      # Pipeline completo ponta a ponta
```

### Opção B — Execução no Databricks (Unity Catalog + Delta + Workflow)

1. Conecte o repositório em **Workspace → Git Folders** (branch `main`).
2. Defina `TRANSPARENCIA_API_KEY` (via Databricks Secrets, variáveis de ambiente do cluster ou `.env` no workspace).
3. Escolha a orquestração:
   - **Notebook Orquestrador Fail-Fast:** execute [`notebooks/00_orquestrador_e2e.py`](notebooks/00_orquestrador_e2e.py) (roda `pytest` sem escrita de bytecode/cache no Workspace e encadeia `01` → `02` → `03` → `04`).
   - **Databricks Workflow (DAG versionada):** importe [`workflows/convenios_pipeline_job.json`](workflows/convenios_pipeline_job.json) em **Workflows → Jobs**.
4. Execute [`notebooks/05_exploracao_negocio.py`](notebooks/05_exploracao_negocio.py) para explorar as 8 consultas analíticas sobre a OBT e os 2 Data Marts Gold.

---

## 7. Governança, Otimização, Testes & Documentação

- **Write-Audit-Publish (WAP) com 40 Regras de Data Quality:** valida todas as 3 tabelas Gold em staging (`21 + 11 + 8` regras) e exporta 6 relatórios JSON/CSV antes de publicar a camada Gold oficial.
- **Eliminação de *Small Files*:** ajuste de `spark.sql.shuffle.partitions=4` no modo local e compactação por partição reduziram a Silver de **380 → 4 arquivos (-98,9%)** e a Gold OBT de **17 → 3 arquivos (1 `.parquet` por partição `ano=2025/mes=1..3`)**.
- **Testes Automatizados & CI:** **25/25 testes passando** (`pytest -v`) e CI automático em [`.github/workflows/ci.yml`](.github/workflows/ci.yml) (Python 3.12 + Java 17).
- **Decisões de Arquitetura (ADRs 001–010):** documentadas em [`docs/DECISIONS.md`](docs/DECISIONS.md).

---

## 8. Estrutura do Repositório

```text
gov-br-convenios-pipeline/
├── .github/workflows/ci.yml              # CI automático (Python 3.12 + Java 17 + pytest)
├── docs/DECISIONS.md                     # Registro de Decisões de Arquitetura (ADRs 001–010)
├── notebooks/                            # Notebooks modulares no Databricks (00 a 05)
├── workflows/convenios_pipeline_job.json # Definição versionada do Databricks Workflow (DAG)
├── sql/
│   ├── silver/                           # 01_convenios, 02_ibge_localidades_pop, 03_ibge_ipca, 04_bcb_dolar
│   └── gold/                             # 01_convenios_enriquecidos, 02_mart_equidade_regional_uf, 03_mart_gargalos_execucao_orgao
├── src/
│   ├── config/settings.py                # Carregamento e validação via .env / os.getenv
│   ├── core/                             # exceptions, logger, http_client, spark_factory
│   ├── extractors/                       # base, transparencia, ibge, bcb
│   ├── transformers/sql_runner.py        # Executor de scripts .sql em Spark SQL
│   ├── quality/                          # rules.py e validator.py (40 regras OBT + Marts)
│   ├── loaders/                          # storage.py (Local vs Databricks + UC comments) e parquet_loader.py
│   └── main.py                           # Orquestrador CLI (--step all|bronze|silver|gold|quality)
├── tests/                                # 25 testes pytest (HTTP, extratores, SQL, DQ/WAP, Marts, idempotência)
├── output/
│   ├── gold/                             # 3 datasets particionados por ano/mes (Parquet + Snappy)
│   └── reports/                          # 6 relatórios de auditoria de Data Quality (JSON e CSV)
├── .env.example
├── requirements.txt
└── run.sh                                # Execução ponta a ponta (pré-checks + pytest + pipeline)
```
