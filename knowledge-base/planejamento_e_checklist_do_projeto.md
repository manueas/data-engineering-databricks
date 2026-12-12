# Planejamento de Projeto — Raio-X de Convênios Federais (FT03 – Projeto 1)

**Status:** Planejamento Concluído (Etapas 1 e 2)
**Data de Criação:** 23/11/2026
**Meta de Entrega:** Quinta-feira, 26/11/2026 *(prazo limite oficial estendido: Segunda-feira, 30/11/2026)*
**Ambiente:** Arquitetura Híbrida (**Databricks Free Edition com Unity Catalog + Delta Lake** & **PySpark Local** via `run.sh`)

---

## 1. Definição de Negócio

### 1.1 Contexto e Cliente
* **Cliente / Área Demandante:** Consultoria de Políticas Públicas / Inteligência Governamental (ou Diretoria de Relações Institucionais / Compliance).
* **Dor Atual:** Dados de repasses federais (convênios) estão dispersos em JSONs aninhados complexos e sem contexto demográfico ou macroeconômico. Avaliar apenas valores brutos distorce a análise regional, esconde gargalos entre valor conveniado e efetivamente liberado e ignora o impacto da inflação regional e do câmbio.

### 1.2 Pergunta Principal de Negócio
> *"Como os recursos federais via convênios estão sendo distribuídos e efetivamente liberados pelas regiões e estados do Brasil em relação ao tamanho de sua população, considerando o impacto da inflação regional (IPCA) e do câmbio (Dólar), e onde existem gargalos de execução ou alta concentração em convenentes recorrentes?"*

### 1.3 Perguntas Táticas Respondidas pelo Dataset Final (Camada Gold)
1. **Equidade Regional (*Per Capita*):** Quais UFs e regiões recebem mais e menos recursos federais por habitante?
2. **Eficiência Financeira:** Qual a taxa média de liberação (`valor_liberado / valor_global`) por órgão concedente e por UF?
3. **Impacto Macroeconômico:** Qual o valor dos repasses em Dólar (PTAX) e qual o cenário inflacionário (IPCA mensal/12m) daquela UF no mês de celebração?
4. **Concentração e Recorrência:** Quais Ministérios/Órgãos Máximos e convenentes concentram maior recorrência e volume de recursos (calculado via SQL *Window Functions*)?

### 1.4 Produto de Dados (Entrega de Negócio) e Recorrência (SLA)
* **Entrega:**
  * Camada analítica governada em **Delta Table (`gold`)** no Unity Catalog (pronta para Databricks SQL / BI).
  * Dataset analítico exportado em **`output/gold/convenios_enriquecidos/`** (**Parquet + Snappy**, particionado por `ano/mes`), atendendo ao entregável obrigatório no GitHub.
  * Relatório de Auditoria e Governança em **`output/reports/data_quality_report.json`** (e `.csv`).
* **Recorrência em Produção:** **Batch Diário (D-1, ex.: 03h00)**.
  * *Portal da Transparência (Fato):* Atualização diária/contínua; reprocessamento idempotente sobrescreve apenas as partições (`ano/mes`) afetadas.
  * *Banco Central (Dólar PTAX):* Atualização diária (dias úteis).
  * *IBGE (IPCA Regional):* Atualização mensal.
  * *IBGE (Localidades/População):* Baixa volatilidade (anual/censitária), mantida configurável e idempotente.
  * *Por que Batch e não Streaming?* Decisões de políticas públicas e auditoria são táticas/estratégicas; streaming elevaria custo e complexidade sem ganho real de negócio.

---

## 2. Fontes de Dados (3 APIs Públicas Brasileiras de Domínios Distintos)

| # | Domínio | API / Fonte | Autenticação | Papel no Pipeline & Complexidade |
| :-: | :--- | :--- | :--- | :--- |
| **1** | **Finanças Públicas** | **Portal da Transparência (CGU)** (`/api-de-dados/convenios`) | Chave de API no header (`chave-api-dados`) via `.env` *(token já gerado)* | Tabela Fato; paginação; *rate-limit* rigoroso; JSON aninhado em 3–4 níveis (`unidadeGestora -> orgaoVinculado -> orgaoMaximo`, `municipio -> uf`, `subfuncao -> funcao`). |
| **2** | **Geografia, Demografia & Inflação Regional** | **IBGE** (Localidades + Agregados/SIDRA: População + **Tabela 7060 IPCA Regional/Nacional**) | Pública (sem chave) | Dimensão Geodemográfica + IPCA por UF; JSON com **arrays aninhados em múltiplos níveis** (`resultados[] -> series[] -> localidade`) para **`EXPLODE` em Spark SQL**. |
| **3** | **Macroeconomia / Câmbio** | **Banco Central (BCB — API SGS, Série 1)** | Pública (sem chave) | Série temporal diária do **Dólar PTAX (venda)**; agregação mensal em SQL para JOIN temporal e conversão cambial (`valor_global_usd`, `valor_liberado_usd`). |

### Regra de Negócio Especial — IPCA Regionalizado
* O IBGE (Tabela 7060) publica IPCA para **16 localidades** (10 Regiões Metropolitanas + 6 Capitais) além do índice **Brasil (Nacional)**.
* No SQL da camada Gold, faremos `LEFT JOIN` por `ano_mes` + `sigla_uf`. Para as 11 UFs sem índice próprio, aplicaremos `COALESCE` com o **IPCA Nacional** e preencheremos a coluna de auditoria `tipo_referencia_ipca` (`'REGIONAL_UF'` ou `'NACIONAL_FALLBACK'`).

---

## 3. Arquitetura, Engenharia de Software e Dados

### 3.1 Lakehouse Híbrido (Unity Catalog + Delta Lake + Local `run.sh`)
* **Desacoplamento de Ambiente (`SparkSessionFactory` + `StorageAdapter`):**
  * **No Databricks Free Edition:**
    * **Landing / Pouso:** JSONs brutos gravados em **Unity Catalog Volumes** (`/Volumes/<catalog>/landing/raw_apis/`).
    * **Medallion (Bronze → Silver → Gold):** Persistência em **Delta Tables** no Unity Catalog (transações ACID, *Schema Enforcement*, *Time Travel* e idempotência nativa).
    * **Saída Obrigatória (`output/`):** Exportação da Gold validada para **Parquet + Snappy** particionado por `ano/mes`.
  * **No Ambiente Local (`run.sh`):**
    * Usa o mesmo código `src/` e `sql/`, gravando camadas intermediárias em `data/` (`landing`, `bronze`, `silver`) e gerando exatamente a mesma saída final em `output/` (`.parquet` + Snappy particionado por `ano/mes`) e relatório de Data Quality.
* **Separação Estrita de Responsabilidades:**
  * Lógica de engenharia em arquivos **`.py`** dentro de `src/` (POO, Type Hints, herança via `ABC`, injeção de dependência e desacoplamento).
  * Transformações analíticas em arquivos **`.sql`** dentro de `sql/` (Spark SQL).
  * **Notebooks Databricks (`notebooks/`)** usados **exclusivamente** para orquestração, *Quality Gates* e exploração final.

### 3.2 Orquestração Modular (3 Portas de Entrada, Zero Duplicação)
1. **Orquestração Interativa no Databricks (`notebooks/00_orquestrador_e2e.py`):**
   * Executa `pytest tests/` como *quality gate* inicial e chama os notebooks modulares (`01 -> 02 -> 03 -> 04`) via `dbutils.notebook.run()` com tratamento de exceções (*Fail-Fast* / *Circuit Breaker*).
2. **Orquestração de Produção no Databricks (`Databricks Workflow / Job`):**
   * DAG visual configurado no Databricks Free Edition encadeando as 4 *tasks* (`01_ingestao_bronze` → `02_transformacao_silver` → `03_enriquecimento_gold` → `04_data_quality_e_export`), com *retry* por tarefa e agendamento D-1 (pausado).
   * Definição do Workflow versionada como código no repositório em `workflows/convenios_pipeline_job.json`.
3. **Orquestração Local / Reprodutibilidade (`run.sh`):**
   * Executa `pytest tests/ -v && python -m src.main` localmente, garantindo execução ponta a ponta em comando único para qualquer avaliador.

### 3.3 Quality Gates entre Etapas (Circuit Breakers)
* **Gate 0 (Pré-execução):** `pytest` valida resiliência HTTP, regras de DQ e idempotência antes de consumir APIs.
* **Gate 1 (Pós-Bronze):** Verifica gravação dos arquivos de pouso e contagem de registros (> 0) antes de liberar a Silver.
* **Gate 2 (Pós-Silver):** Valida schema esperado e ausência de duplicatas na chave primária antes de liberar a Gold.
* **Gate 3 (Pós-Gold / Data Quality):** Executa `DataQualityEngine` completo (schema, *null ratio*, unicidade e intervalos). O relatório JSON/CSV é sempre exportado para auditoria, mas a gravação final em `output/` (`.parquet`) só ocorre se os testes críticos passarem.

### 3.4 Idempotência, Testes e Documentação
* **Idempotência:** Sobrescrita determinística na Landing/Bronze e `partitionOverwriteMode = dynamic` (ou `replaceWhere` no Delta) na Gold. Reexecutar múltiplas vezes para o mesmo período gera exatamente o mesmo estado final, sem duplicação.
* **CI Automatizado:** `.github/workflows/ci.yml` executa `pytest` automaticamente a cada push.
* **Material de Estudo:** Arquivo único `docs/DECISIONS.md` em formato ADR (*Contexto, Decisão, Alternativas, Consequências*), atualizado continuamente durante o desenvolvimento.

### 3.5 Estrutura de Pastas Planejada (Criação: Terça-feira)
```text
gov-br-convenios-pipeline/
├── .github/workflows/ci.yml
├── docs/
│   ├── PLANO_PROJETO.md                 # Este documento de planejamento e checklist
│   └── DECISIONS.md                     # ADRs em arquivo único para estudo da apresentação
├── workflows/
│   └── convenios_pipeline_job.json      # Definição do Databricks Workflow (Workflow as Code)
├── notebooks/                           # Orquestração modular no Databricks Free Edition
│   ├── 00_orquestrador_e2e.py           # Mestre interativo (pytest + 01 -> 02 -> 03 -> 04 com Fail-Fast)
│   ├── 01_ingestao_bronze.py            # 3 APIs -> Volume (Landing) -> Delta Bronze + Gate 1
│   ├── 02_transformacao_silver.py       # sql/silver/*.sql -> Delta Silver + Gate 2
│   ├── 03_enriquecimento_gold.py        # sql/gold/*.sql -> Delta Gold
│   ├── 04_data_quality_e_export.py      # DataQualityEngine + Report JSON/CSV + Export output/ (.parquet)
│   └── 05_exploracao_negocio.py         # Queries finais de negócio para a apresentação
├── sql/
│   ├── silver/
│   │   ├── 01_convenios_silver.sql
│   │   ├── 02_ibge_localidades_pop.sql
│   │   ├── 03_ibge_ipca_regional.sql
│   │   └── 04_bcb_dolar_mensal.sql
│   └── gold/
│       └── 01_convenios_enriquecidos.sql
├── src/
│   ├── config/settings.py
│   ├── core/                            # exceptions.py, http_client.py, logger.py, spark_factory.py
│   ├── extractors/                      # base.py, transparencia_extractor.py, ibge_extractor.py, bcb_extractor.py
│   ├── transformers/sql_runner.py
│   ├── quality/                         # rules.py, validator.py
│   ├── loaders/                         # storage_adapter.py (Unity Catalog/Delta vs Local) + parquet_loader.py
│   └── main.py
├── tests/                               # test_http_client.py, test_quality_engine.py, test_idempotency.py
├── output/                              # gold/ (.parquet + Snappy) e reports/ (JSON/CSV)
├── .env.example
├── .gitignore
├── requirements.txt
├── run.sh
└── README.md
```

---

## 4. Revisão de Conformidade — Checklist de Requisitos Obrigatórios

Cruzamento direto entre a especificação oficial (*Desafio Python – FT03 – Projeto 1*) e o que foi planejado. **Resultado da auditoria: 100% dos requisitos obrigatórios cobertos.**

### 4.1 Extração de Dados & APIs (Seção 2.1 do Edital)
- [ ] **Mínimo de 2 APIs públicas de domínios distintos** → *Planejado: 3 APIs (CGU Finanças Públicas + IBGE Geografia/Demografia/IPCA + BCB Macroeconomia).*
- [ ] **Resiliência (rate-limiting + retentativas + tratamento de erros)** → *Planejado: `ResilientHTTPClient` em POO com controle de taxa, retry com backoff exponencial e exceções customizadas.*
- [ ] **Segurança de credenciais (`.env` / `os.getenv`, sem commit de chaves)** → *Planejado: Chave real do Portal da Transparência carregada via `.env` / `os.getenv`, `.env` no `.gitignore` e `.env.example` versionado.*

### 4.2 Transformação & SQL (Seção 2.2 do Edital)
- [ ] **Scripts modulares em Python (funções limpas + Type Hints)** → *Planejado: Estrutura modular em `src/` com POO, Type Hints, docstrings e logging estruturado.*
- [ ] **Desaninhamento de coleções complexas via SQL (`EXPLODE`/`UNNEST`)** → *Planejado: `EXPLODE` múltiplo em arrays do IBGE (Localidades/População e IPCA Tabela 7060) + flatten de structs aninhados de 3–4 níveis da CGU via Spark SQL.*
- [ ] **Transformação 1 — Padronização de tipos e datas** → *Planejado: Datas `dd/MM/yyyy` para `DATE` ISO (`yyyy-MM-dd`) e valores monetários para `DECIMAL(18,2)`.*
- [ ] **Transformação 2 — Tratamento de nulos** → *Planejado: `COALESCE` semântico para campos opcionais, valores financeiros nulos → `0.00` e fallback do IPCA regional para nacional.*
- [ ] **Transformação 3 — Deduplicação** → *Planejado: `ROW_NUMBER() OVER (PARTITION BY id_convenio ...)` em SQL garantindo unicidade.*
- [ ] **Transformação 4 — Cruzamento de fontes (`JOIN`)** → *Planejado: `LEFT JOIN` Geográfico (CGU × IBGE) + `LEFT JOIN` Temporal (CGU × BCB Dólar e IPCA Regional).*
- [ ] **Transformação 5 — Enriquecimento de métricas** → *Planejado: `taxa_execucao_financeira`, `valor_per_capita`, `valor_global_usd`, `duracao_vigencia_dias`, `tipo_referencia_ipca` e recorrência de convenentes via Window Functions.*

### 4.3 Data Quality & Persistência (Seção 2.3 do Edital)
- [ ] **Validações automatizadas de Data Quality (Schema, Null Ratio, Unicidade e Testes de Intervalo)** → *Planejado: `DataQualityEngine` com regras desacopladas em `src/quality/`.*
- [ ] **Relatório de auditoria de qualidade em JSON ou CSV** → *Planejado: Exportação automática em `output/reports/data_quality_report.json` (e `.csv`).*
- [ ] **Formato colunar (Parquet ou Delta Lake) com compressão Snappy** → *Planejado: Delta Tables nas camadas Medallion (Unity Catalog) + exportação final em Parquet com compressão `snappy` em `output/`.*
- [ ] **Particionamento temporal adequado (ex.: `ano/mes`)** → *Planejado: Particionamento físico `ano=YYYY/mes=MM` com sobrescrita dinâmica idempotente.*

### 4.4 Entregáveis Obrigatórios & Entrega (Seções 3 e 5 do Edital)
- [ ] **Repositório público no GitHub com estrutura modular em `src/`**
- [ ] **`README.md` completo** (instruções de execução, variáveis de ambiente e documentação das 3 APIs)
- [ ] **`requirements.txt`** com dependências exatas
- [ ] **`run.sh`** (executável ponta a ponta rodando `pytest` + pipeline)
- [ ] **Dataset persistido em `output/` (`.parquet`)**
- [ ] **Relatório de Data Quality (JSON/CSV)**

### 4.5 Diferenciais Arquiteturais Definidos por Você
- [ ] **Unity Catalog (Volumes de pouso) + Delta Tables (Medallion Bronze/Silver/Gold)**
- [ ] **Notebooks Databricks modulares por etapa (`01` a `04`) com *Quality Gates* (*Fail-Fast*)**
- [ ] **Dupla orquestração no Databricks:** Notebook mestre (`00_orquestrador_e2e.py`) + **Databricks Workflow (DAG)** versionado em `workflows/convenios_pipeline_job.json`
- [ ] **Testes Unitários (`pytest`)** integrados em modo *Fail-Fast* no `run.sh`, no Databricks e no GitHub Actions
- [ ] **Documentação de Decisões (`docs/DECISIONS.md`)** em arquivo único para estudo da apresentação
- [ ] **Validação prática de idempotência** (rodar 2x seguidas e comprovar zero duplicação)

---

## 5. Cronograma Ajustado (Entrega: Quinta-feira, 26/11)

| Dia | Foco | Tarefas Principais | Status |
| :--- | :--- | :--- | :---: |
| **Segunda (23/11)** | **Etapas 1 e 2: Planejamento & Negócio** | Definição da entrega de negócio, 3 APIs, token CGU gerado, arquitetura Lakehouse Híbrida (Unity Catalog + Delta + dupla orquestração), revisão de requisitos e fechamento deste `PLANO_PROJETO.md`. | **Concluído** |
| **Terça (24/11)** | **Setup Git + Extração + SQL + Testes (Parte 1)** | Criar repositório Git e estrutura de pastas (`.gitignore`, `.env.example`, `requirements.txt`), iniciar `docs/DECISIONS.md`, implementar `core/` (HTTP resiliente + SparkFactory), 3 extratores em POO, `test_http_client.py` e scripts `.sql` (Silver + Gold). | Pendente |
| **Quarta (25/11)** | **Data Quality + Persistência + Orquestração + Testes (Parte 2)** | Implementar `DataQualityEngine` + relatório JSON/CSV, `StorageAdapter` (Unity Catalog/Delta + Local) e `ParquetLoader`, `test_quality_engine.py`, `test_idempotency.py`, `main.py`, notebooks modulares (`00` a `05`), `workflows/convenios_pipeline_job.json`, `run.sh` e `.github/workflows/ci.yml`. | Pendente |
| **Quinta (26/11)** | **Validação E2E + `README.md` + Revisão Final** | Executar pipeline ponta a ponta (Databricks Workflow + `run.sh` local, validando idempotência 2x), finalizar `README.md`, revisar `docs/DECISIONS.md` para apresentação, checar todos os itens do Checklist (Seção 4) e validar repositório público no GitHub. | Pendente |
| **Sex–Seg (27–30/11)** | **Margem de Segurança / Estudo** | Buffer para ajustes finos e preparação da apresentação (prazo final: 30/11). | Buffer |
