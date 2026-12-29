# Plano de Execução — Épicos, Tasks & Cronograma (12/12 → 30/12/2026)

**Projeto:** Gov-BR Finanças Públicas & Macro Lakehouse (Databricks Free Edition — Nível Pleno+)
**Prazo Oficial de Entrega:** `30/12/2026 - 12h`
**Meta Estratégica de Go-Live do Workflow (`06h00 BRT`, `UNPAUSED`):** `21/12/2026` *(acumulando ~9 execuções diárias reais em `ops.pipeline_run_audit` e histórico real de Time Travel até a banca)*.

### Diretrizes Transversais de Execução (Válidas para Todos os Épicos)
- **Gestão Ágil Leve (sem burocracia):** execução incremental por **Épico → Task** em branches curtas (`feature/*`, `fix/*`, `docs/*`), validando cada entrega com `pytest`/checks, marcando `[x]` neste backlog e mantendo documentação viva sincronizada (`docs/PLANO_IMPLEMENTACAO.md`, `docs/DATA_SYSTEM_DESIGN.md`, `docs/DECISIONS.md`, `docs/LESSONS_LEARNED.md` e `README.md`) sempre que houver mudança de decisão.
- **Lições Aprendidas (`docs/LESSONS_LEARNED.md`):** registrar toda descoberta real de API, particularidade Serverless ou mudança de rota de forma objetiva.
- **Código e texto humanos (zero verborragia):** docstrings curtas e objetivas (1–2 linhas explicando para que cada classe/método serve); comentários apenas para explicar o *porquê* de regras não óbvias (ex.: inversão `uf.sigla ↔ uf.nome` da CGU).
- **Reaproveitamento explícito (`gov-br-convenios-pipeline`):** cada task sinaliza o que será `[REAPROVEITAR]` direto do repo anterior, `[EVOLUIR]` a partir dele ou `[NOVO]`.
- **Databricks-Native First:** priorizar 100% recursos nativos do Databricks Free Edition (Unity Catalog, Volumes, Delta `MERGE INTO`, Liquid Clustering `CLUSTER BY`, `OPTIMIZE`, `VACUUM`, Time Travel, `_metadata.file_path`, Widgets, Secrets, `taskValues`, Workflows `environments`/`ALL_DONE`, AI/BI Dashboard e SQL Alerts). O que não for nativo (`requests`, `ResilientHTTPClient`/`http_policy`, `DataQualityEngine` WAP, tabelas `ops.*` e CI GitHub Actions) é justificado em toda a documentação.

---

## Visão Geral dos Épicos & Dependências

```mermaid
flowchart LR
    E01["E01: Git, Security & CI/CD"] --> E02["E02: Config 3-Camadas, Core HTTP & Obs"]
    E02 --> E03["E03: Extratores POO (6 APIs)"]
    E03 --> E04["E04: Landing, Bronze & Silver MERGE"]
    E04 --> E05["E05: Gold Star Schema, WAP & Delta Gov"]
    E05 --> E06["E06: Notebooks, Workflow 11 Tasks & Go-Live"]
    E06 --> E07["E07: AI/BI Dashboard, UI Tuning & Alertas"]
    E07 --> E08["E08: README Final, Revisão & Entrega 30/12"]
    E08 --> E09["E09: Paralelismo, Lookback D-7 & Backfill 2019–2025"]
```

---

## E01 — Fundação Git, Shift-Left Security & CI/CD Autônomo
- **Branch sugerida:** `feature/e01-repo-foundation-cicd`
- **Objetivo:** Preparar o repositório seguro desde o commit zero, impedindo vazamento de segredos ou upload de arquivos pesados (`input/`), com CI/CD autônomo pronto.
- **Tasks:**
  - [x] **T1.1** Criar `.gitignore` defensivo (bloqueando `.env`, `*.key`, `input/`, `data/`, `output/`, caches Python/pytest) e `.env.example`.
  - [x] **T1.2** Criar `requirements.txt` (runtime enxuto Serverless), `requirements-dev.txt` (testes/lint/security) e `pyproject.toml` (`ruff`, `pytest --cov=src --cov-fail-under=80`, `bandit`).
  - [x] **T1.3** Configurar `.pre-commit-config.yaml` (`ruff`, `gitleaks`, `check-json`, `check-added-large-files`) e `.github/pull_request_template.md`.
  - [x] **T1.4** Implementar `.github/workflows/ci.yml` (`lint-and-contracts`, `security-scan` com `gitleaks`/`bandit`/`pip-audit`, `unit-tests`) com `permissions: contents: read`.
  - [x] **T1.5** Implementar `.github/workflows/cd-databricks.yml` (sync automático do Databricks Git Folder na `main` via GitHub Secrets).
  - [x] **T1.6** Configurar repositório remoto no GitHub (branch `main` protegida), conectar Databricks Git Folder e criar Secret Scope no Databricks Free Edition com `TRANSPARENCIA_API_KEY`.
- **Critério de Aceite (DoD):** Primeiro PR aberto e mergeado na `main` com todos os jobs do `ci.yml` verdes e `input/` fora do rastreamento Git.

---

## E02 — Configuração em 3 Camadas, Core HTTP Catch-All & Observabilidade Base
- **Branch sugerida:** `feature/e02-core-http-observability`
- **Dependência:** `E01`
- **Objetivo:** Construir a espinha dorsal em POO desacoplada, resiliente a qualquer retorno numérico de API e instrumentada para os 5 pilares conceituais de observabilidade.
- **Tasks:**
  - [x] **T2.1** Criar arquivos JSON declarativos `config/apis/cgu.json`, `config/apis/ibge.json` e `config/apis/bcb.json`.
  - [x] **T2.2** Implementar `src/config/settings.py` e `src/config/api_config_loader.py` (merge `JSON + dbutils.widgets + dbutils.secrets.get`, janela dinâmica `AUTO` = `D-30..D-1` e guard regex anti-SQL Injection).
  - [x] **T2.3** `[EVOLUIR]` Evoluir `src/core/exceptions.py` (hierarquia tipada herdada + `APIUnexpectedStatusError`, `APICircuitOpenError`, `APIPaginationLoopError`) e `src/core/logger.py` (JSON estruturado com `run_id` e redação de segredos).
  - [x] **T2.4** `[REAPROVEITAR + EVOLUIR]` Trazer o `RateLimiter` thread-safe de `gov-br-convenios-pipeline`, criar `src/core/http_policy.py` (catch-all `2xx`/`3xx`/`4xx`/`5xx`/CDN/exóticos) e evoluir `src/core/http_client.py` (`CircuitBreaker`, `PayloadGuard` para 200-HTML/BOM/encoding e telemetria).
  - [x] **T2.5** `[NOVO]` Implementar `src/observability/telemetry.py` (`ObservabilityContext.track_step()`), `src/observability/anomaly.py` (`VolumeAnomalyDetector` vs. média móvel 7 runs) e `src/observability/ops_writer.py` (escrita *fail-safe* nas 4 tabelas `ops.*`).
  - [x] **T2.6** Escrever testes unitários: `tests/test_http_client.py`, `tests/test_settings_and_sql_runner.py` e `tests/test_observability.py`.
- **Critério de Aceite (DoD):** `pytest` verde com cobertura >= 80% no `core/`, `config/` e `observability/`, incluindo todos os códigos HTTP mapeados e não mapeados.

---

## E03 — Extratores POO & Validação de Contratos Reais (6 Endpoints)
- **Branch sugerida:** `feature/e03-api-extractors`
- **Dependência:** `E02`
- **Objetivo:** Implementar os extratores dos 3 domínios (CGU, IBGE, BCB) com proteção anti-loop, escrita atômica na Landing e *stale fallback*.
- **Tasks:**
  - [x] **T3.1** `[EVOLUIR]` Evoluir `src/extractors/base.py` (`BaseExtractor(ABC)` Template Method: `preflight_check()`, paginação com hash SHA-256 anti-loop, `validate_payload()`, gravação particionada `entidade/ano=YYYY/mes=MM/dia=DD/` + `_manifest.json` atômico + *stale fallback*).
  - [x] **T3.2** `[REAPROVEITAR + NOVO]` Reaproveitar `build_monthly_windows` e lógica base de `TransparenciaConveniosExtractor` em `src/extractors/transparencia_extractor.py`, adicionando `EmendasExtractor` (paginação por ano).
  - [x] **T3.3** `[REAPROVEITAR + EVOLUIR]` Reaproveitar `build_year_month_periods` e chunking de 12 períodos de `IBGEExtractor` em `src/extractors/ibge_extractor.py`, separando `IBGEMunicipiosExtractor`, `IBGEPopulacaoExtractor` (`allow_stale_fallback=True`) e `IBGEIpcaExtractor`.
  - [x] **T3.4** `[REAPROVEITAR + NOVO]` Reaproveitar `BCBDolarExtractor` em `src/extractors/bcb_extractor.py` (`BCBPTAXExtractor`) e adicionar `BCBFocusExtractor` (paginação OData `$top`/`$skip`/`$filter`).
  - [x] **T3.5** Validar amostras reais dos payloads de `/api-de-dados/emendas` e `/olinda/.../ExpectativaMercadoMensais` para confirmar nomes exatos de campos antes de fechar a Silver.
  - [x] **T3.6** Escrever `tests/test_extractors.py` (janelas mensais, chunking, OData, hash anti-loop, truncamento `max_pages`, manifest atômico e *stale fallback*).
- **Critério de Aceite (DoD):** Todos os 6 extratores cobertos por testes unitários no CI e validados contra contratos reais HTTPS 443.

---

## E04 — Camadas Bronze (`replaceWhere` + Quarentena) & Silver (`MERGE INTO` + LGPD)
- **Branch sugerida:** `feature/e04-bronze-silver-medallion`
- **Dependência:** `E03`
- **Objetivo:** Garantir ingestão fiel e idempotente na Bronze e transformação relacional incremental com `MERGE INTO` + `_record_hash` na Silver.
- **Tasks:**
  - [x] **T4.1** Implementar `src/bronze/ingestor.py` (`_metadata.file_path`, isolamento de `_corrupt_record` em `bronze._quarantine_corrupt_records`, gravação idempotente com `replaceWhere("_extraction_date = ...")` + `mergeSchema=true`).
  - [x] **T4.2** `[REAPROVEITAR + NOVO]` Reaproveitar `SQLTransformer` em `src/transformers/sql_runner.py` (evoluindo para templates parametrizados `${catalog}`, `${schema_*}`) e criar `src/transformers/silver_upserter.py` (`MERGE INTO` por PK + `_record_hash`, Liquid Clustering `CLUSTER BY`, coleta de `operationMetrics`).
  - [x] **T4.3** `[REAPROVEITAR + EXPANDIR]` Portar e expandir scripts `sql/silver/`:
    - `01_convenios.sql` *(reaproveita inversão `uf.sigla ↔ uf.nome` e datas mistas ISO/BR + adiciona mascaramento CPF LGPD e `_record_hash`)*
    - `02_emendas.sql` *(novo: normalização monetária BR + mapeamento de `localidadeDoGasto` para UFs e membros Kimball `BR`/`EX`/`RG`/`NI`)*
    - `03_ibge_localidades_pop.sql` & `04_ibge_ipca_regional.sql` *(reaproveita triplo `LATERAL VIEW EXPLODE` + `MAP` e tratamento `'...'`/`'-'`)*
    - `05_bcb_dolar_mensal.sql` *(reaproveitado)* & `06_bcb_focus_mensal.sql` *(novo)*
- **Critério de Aceite (DoD):** Scripts SQL validados no CI (placeholders e sintaxe), `BronzeIngestor` e `SilverUpserter` integrados ao `ObservabilityContext`.

---

## E05 — Camada Gold (Star Schema + 3 Marts), WAP Data Quality & Governança Delta
- **Branch sugerida:** `feature/e05-gold-wap-governance`
- **Dependência:** `E04`
- **Objetivo:** Entregar a modelagem analítica governada sob Write-Audit-Publish, com integridade referencial, comentários no Unity Catalog, Liquid Clustering e Time Travel.
- **Tasks:**
  - [x] **T5.1** `[REAPROVEITAR + EXPANDIR]` Portar regras de negócio Gold do repo anterior e estruturar `sql/gold/` (Star Schema + 3 Data Marts):
    - Dimensões: `01_dim_tempo.sql`, `02_dim_geografia.sql` (com membros especiais `BR`/`EX`/`RG`/`NI`), `03_dim_orgao.sql`, `04_dim_macro_mensal.sql` (reaproveita fallback `REGIONAL_UF` → `NACIONAL_FALLBACK` + adiciona desvio Focus).
    - Fatos: `05_fct_convenios.sql` (reaproveita contrapartida, USD, erosão inflacionária, alerta execução parada e Window Functions), `06_fct_emendas.sql` (novo).
    - Data Marts: `07_mart_equidade_regional_uf.sql` e `08_mart_gargalos_execucao_orgao.sql` (reaproveitados/adaptados), `09_mart_convenios_vs_emendas_funcao.sql` (novo).
  - [x] **T5.2** `[REAPROVEITAR + EVOLUIR]` Trazer `DataQualityRule(ABC)` e `DataQualityEngine` (WAP + gravação em `ops.data_quality_history`) de `gov-br-convenios-pipeline`, adicionar `ReferentialIntegrityRule` e criar `src/quality/gate_runner.py` (Gates 1–5).
  - [x] **T5.3** Implementar `src/governance/catalog_comments.py` (`COMMENT ON TABLE` + `ALTER COLUMN COMMENT` em toda a Gold) e `src/governance/delta_manager.py` (`OPTIMIZE`, `VACUUM RETAIN 720 HOURS`, `DESCRIBE HISTORY` e consulta `VERSION AS OF`).
  - [x] **T5.4** Escrever `tests/test_quality_engine.py` (incluindo `ReferentialIntegrityRule`, gravação em `ops.data_quality_history` antes do fail-fast e bloqueio WAP) e `tests/test_governance_and_gold.py`.
- **Critério de Aceite (DoD):** Suíte completa `pytest` verde (>= 80% cobertura em `src/`), todas as tabelas Gold cobertas por regras DQ e comentários de catálogo.

---

## E06 — Notebooks Parametrizados, Workflow DAG (11 Tarefas) & Go-Live Agendado
- **Branch sugerida:** `feature/e06-notebooks-workflow-golive`
- **Dependência:** `E05`
- **Objetivo:** Orquestrar todo o pipeline no Databricks Free Edition Serverless, comprovar idempotência 2x e ativar o agendamento diário às 06h00 BRT (`UNPAUSED`).
- **Tasks:**
  - [x] **T6.1** Criar notebooks finos parametrizados com `dbutils.widgets` (`00_preflight_ops.py`, `01_ingestao_apis_landing.py`, `99_gate_validator.py`, `02_camada_bronze.py`, `03_camada_silver_upsert.py`, `04_camada_gold_staging.py`, `05_quality_wap_publish_governanca.py`, `06_smoke_test_bi_e_exploracao.py`, `07_ops_audit_summary.py`).
  - [x] **T6.2** `[REAPROVEITAR + EVOLUIR]` Partir da estrutura de `workflows/convenios_pipeline_job.json` para criar `workflows/gov_br_lakehouse_job.json` (Serverless `environments`, 11 tarefas, Gates com `max_retries=0`, Ingestão com `max_retries=2`, `07_ops_audit_summary` com `run_if="ALL_DONE"`, `max_concurrent_runs=1`, agendamento `0 0 6 * * ?` `America/Sao_Paulo` `UNPAUSED`).
  - [x] **T6.3** Executar teste E2E completo no Databricks Free Edition (catálogo `gov_br_lakehouse`) e validar **idempotência 2x** (`numTargetRowsUpdated = 0` na 2ª execução e 0 duplicatas).
  - [x] **T6.4** Ativar o agendamento diário (`UNPAUSED`) e validar sincronização do Git Folder (`cd-databricks.yml` / Databricks CLI).
- **Critério de Aceite (DoD):** Workflow de 11 tarefas rodando 100% verde no Databricks Free Edition, idempotência comprovada e agendamento diário ativo.

---

## E07 — AI/BI Dashboard, Tuning na UI Databricks & Alertas
- **Branch sugerida:** `feature/e07-dashboard-tuning-evidences`
- **Dependência:** `E06`
- **Objetivo:** Construir a camada de visualização executiva + DataOps com a IA do Databricks e coletar provas técnicas de performance/tuning.
- **Tasks:**
  - [x] **T7.1** Criar o **Databricks AI/BI Dashboard** usando os 6 prompts documentados em `docs/DECISIONS.md` (5 abas de negócio + 1 aba DataOps sobre as 4 tabelas `ops.*`).
  - [x] **T7.2** Configurar **Databricks SQL Alerts** sobre `ops.pipeline_run_audit` (`status = 'FAILED'`) e `ops.data_quality_history` (`passed = FALSE AND severity = 'CRITICAL'`).
  - [x] **T7.3** Auditar e printar performance na UI do Databricks Serverless (**Query Profile**: Photon, `BroadcastHashJoin`, *Files Pruned / Data Skipping* antes/depois do `OPTIMIZE` + `CLUSTER BY`, *0 Spill to Disk*, `Catalog Explorer → History` e *Job Run Timeline*).
  - [x] **T7.4** Salvar todas as evidências organizadas em `docs/evidencias/` (DAG de 11 tarefas, histórico de execuções contínuas verdes, Time Travel, Query Profile e AI/BI Dashboard).
- **Critério de Aceite (DoD):** Dashboard publicado e funcional sobre a Gold/`ops.*` + evidências completas salvas em `docs/evidencias/`.

---

## E08 — Documentação Final (`README.md`), Revisão de Arguição & Entrega Oficial
- **Branch sugerida:** `docs/e08-final-readme-delivery`
- **Dependência:** `E07`
- **Objetivo:** Fechar a apresentação, revisar o repositório público contra todos os critérios da Seção 05 do edital e entregar com folga antes de `30/12/2026 - 12h`.
- **Tasks:**
  - [x] **T8.1** Escrever `README.md` técnico completo em linguagem natural e objetiva (problema de negócio, 6 APIs, diagrama Medalhão + Star Schema, explicitação dos **5 pilares conceituais consolidados em 4 tabelas `ops.*`**, justificativa do catálogo padrão **`workspace`** no Free Edition, **tabela Nativo Databricks vs. Customizado**, guia de Secrets/Workflow/AI-BI e links para `docs/`).
  - [x] **T8.2** Atualizar `docs/evidencias/` com o print final do histórico contínuo de execuções diárias (`14/12` → `29/12`, `run_id = 1113933740727459`) e `DESCRIBE HISTORY` (`v132–v142` em `fct_convenios`).
  - [x] **T8.3** Auditar o repositório público no GitHub (zero segredos, `input/` ausente, CI 100% verde, links funcionando) e fazer ensaio de arguição usando `docs/DECISIONS.md`.
  - [ ] **T8.4** Realizar a entrega oficial antes de **30/12/2026 - 12h**.
- **Critério de Aceite (DoD):** 100% dos entregáveis da Seção 05 verificados e entregues com margem de segurança.

---

## E09 — Otimização Incremental (`D-7`), Paralelismo em 2 Níveis & Backfill Histórico (`2019–2025`)
- **Branch sugerida:** `feature/e09-parallelism-backfill-2019`
- **Dependência:** `E06` / `E08`
- **Objetivo:** Recuperar o SLA de `900s` (15 min) no pipeline diário eliminando o gargalo de `D-30` em `convenios` e `bcb_focus`, introduzir paralelismo seguro em 2 níveis (`ThreadPoolExecutor` por domínio na Landing + `for_each_task` Fan-Out/Fan-In no Workflow de Histórico) e carregar a série histórica completa desde **`2019-01`**.
- **Tasks:**
  - [x] **T9.1** `[EVOLUIR]` Ajustar lookback `AUTO` em `src/config/settings.py` para **`D-7..D-1`** (`timedelta(days=7)`), mantendo datas `DD/MM/YYYY` explícitas para backfills.
  - [x] **T9.2** `[EVOLUIR]` Evoluir `IBGEIpcaExtractor` (`src/extractors/ibge_extractor.py` + `config/apis/ibge.json`) com roteamento multi-tabela SIDRA por período (`2938` `<= 201112`, `1419` `201201..201912`, `7060` `>= 202001`) e expansão automática `M-2..M` em janelas curtas incrementais.
  - [x] **T9.3** `[EVOLUIR]` Evoluir `BCBFocusExtractor` (`src/extractors/bcb_extractor.py`) com `$filter=Indicador eq 'IPCA' and Data ge ... and Data le ...` + `$orderby=Data asc` em janelas anuais (reduzindo a carga diária de ~180s para `< 5s` e habilitando backfill desde 2010/2019).
  - [x] **T9.4** `[EVOLUIR]` Ativar **Paralelismo Nível 1** em `notebooks/01_ingestao_apis_landing.py` via `ThreadPoolExecutor(max_workers=3)` agrupado por domínio (`CGU` || `BCB` || `IBGE`), reutilizando `ResilientHTTPClient` thread-safe.
  - [x] **T9.5** `[NOVO]` Criar **Paralelismo Nível 2** com novo Databricks Workflow `workflows/gov_br_lakehouse_backfill_job.json` (`gov-br-lakehouse-historical-backfill`) usando `for_each_task` (`concurrency=3`) na Landing por ano (`2019..2025`) + Fan-In único (`load_mode=full`) para Bronze → Silver → Gold WAP (zero `ConcurrentAppendException` no Delta Lake), com schedule `01:00 BRT` (`PAUSED` por padrão para acionamento controlado na madrugada).
  - [x] **T9.6** `[EVOLUIR]` Atualizar testes unitários (`tests/test_extractors.py`, `tests/test_settings.py`, `tests/test_workflow_and_notebooks.py`), `docs/DECISIONS.md` (novo ADR) e `docs/LESSONS_LEARNED.md`; validar `ruff` + `pytest`, abrir PR e fazer merge em `main`.
  - [x] **T9.7** `[NOVO]` Sincronizar o Git Folder e ambos os Workflows no Databricks, executar o backfill `2019–2025` para **`bcb_ptax,bcb_focus,ibge_ipca,emendas`** (~8 min), deixar o job de histórico pronto/agendado para `convenios` na madrugada (`01:00 BRT`) e validar cobertura contínua desde `2019-01` nas tabelas Gold.
- **Critério de Aceite (DoD):** CI 100% verde, histórico `2019–2026` validado em `gold.dim_macro_mensal` e `gold.fct_emendas`, job de backfill versionado e provisionado no Databricks, e job diário otimizado pronto para cumprir SLA `< 900s`.

---

## E10 — Governança de Cadência (`Reference Data TTL`) & Formalização de CDC em 2 Níveis
- **Branch sugerida:** `feature/e10-cdc-cadence-guard`
- **Dependência:** `E09`
- **Objetivo:** Implementar **Cadence Guard (`refresh_cadence_days`)** declarativo para entidades de baixa frequência (`ibge_municipios` e `ibge_populacao`) preservando a Bronze/Silver intactas, e formalizar tecnicamente a matriz de janelas de atualização (`D-7`, `D-14`, `M-2`) + arquitetura de **CDC em 2 níveis** (Hash-Diff + Delta CDF).
- **Tasks:**
  - [x] **T10.1** `[EVOLUIR]` Adicionar `refresh_cadence_days` em `config/apis/ibge.json` (`ibge_municipios: 30`, `ibge_populacao: 90`) e no contrato `APISourceConfig` (`src/config/api_config_loader.py`).
  - [x] **T10.2** `[EVOLUIR]` Implementar **Cadence Guard (TTL)** em `BaseExtractor` (`src/extractors/base.py`) e suporte idempotente em `BronzeIngestor` (`src/bronze/ingestor.py`) quando `load_mode == "incremental"` e a partição do dia for pulada por cadência (garantindo zero chamadas HTTP redundantes e zero `AnalysisException`).
  - [x] **T10.3** `[TESTAR]` Cobrir cenários unitários do Cadence Guard (TTL válido → pula HTTP; TTL vencido → extrai; `load_mode=full` → ignora TTL; Bronze pula partição pulada por cadência) em `tests/test_extractors.py` e `tests/test_bronze_and_silver.py`.
  - [x] **T10.4** `[DOCS]` Atualizar `docs/DECISIONS.md` (enriquecer `ADR-016` com Matriz de Janelas, criar `ADR-017` sobre CDC em 2 níveis / SCD1 vs. SCD2 / Reference Data e adicionar Perguntas 15–16 ao Guia de Arguição) e `docs/DATA_SYSTEM_DESIGN.md`.
- **Critério de Aceite (DoD):** CI 100% verde (`ruff` + `pytest >= 80%`), entidades de referência protegidas por TTL sem quebrar o DAG incremental, e documentação arquitetural completa para arguição de banca.

---

## E11 — Modernização SQL Databricks (`NAMED_STRUCT` Hash CDC & `QUALIFY`)
- **Branch sugerida:** `feature/e11-sql-named-struct-qualify`
- **Dependência:** `E10`
- **Objetivo:** Adotar idioms modernos do Spark/Databricks SQL nas transformações Silver e Gold sem quebrar o schema do BI: `SHA2(TO_JSON(NAMED_STRUCT(...)), 256)` para `_record_hash` CDC e `QUALIFY ROW_NUMBER() OVER (...) = 1` para deduplicação sem CTEs redundantes.
- **Tasks:**
  - [x] **T11.1** `[EVOLUIR]` Migrar `_record_hash` para `SHA2(TO_JSON(NAMED_STRUCT(...)), 256)` e deduplicação para `QUALIFY ROW_NUMBER() OVER (...) = 1` nos 6 scripts Silver (`sql/silver/01..06`).
  - [x] **T11.2** `[EVOLUIR]` Modernizar `focus_latest` em `sql/gold/04_dim_macro_mensal.sql` com `QUALIFY ROW_NUMBER() OVER (...) = 1`.
  - [x] **T11.3** `[TESTAR]` Adicionar validação de contrato em `tests/test_bronze_and_silver.py` garantindo uso de `NAMED_STRUCT` e `QUALIFY` nos SQLs Silver.
  - [x] **T11.4** `[DOCS]` Registrar **`ADR-018`** em `docs/DECISIONS.md` documentando critérios de uso de `STRUCT`/`NAMED_STRUCT`/`VARIANT` vs. *flattening* em Medalhão + BI.
- **Critério de Aceite (DoD):** CI 100% verde (`ruff` + `pytest >= 80%`), SQLs Silver/Gold validados sem regressão de schema e `ADR-018` publicado.

---

## Cronograma Macro Sugerido (12/12 → 30/12/2026)

| Período | Épicos | Marco / Entrega Intermediária |
| :--- | :---: | :--- |
| **12/12 – 14/12** | **E01 + E02** | Repo Git seguro + CI/CD verde + Core HTTP catch-all + Observabilidade + Testes unitários |
| **15/12 – 16/12** | **E03** | 6 Extratores POO + validação real de payloads CGU Emendas / BCB Focus + `test_extractors.py` |
| **17/12 – 18/12** | **E04 + E05** | Bronze (`replaceWhere`/quarentena), Silver (`MERGE INTO`/LGPD), Gold (Star Schema + Marts), WAP & Delta Gov |
| **19/12 – 21/12** | **E06** | **GO-LIVE:** Notebooks + Workflow de 11 tarefas validado E2E (idempotência 2x) + agendamento `06h00 BRT` ativo |
| **22/12 – 26/12** | **E07** | AI/BI Dashboard (6 prompts) + SQL Alerts + Evidências de Query Profile/Tuning + acompanhamento dos runs diários |
| **27/12 – 29/12** | **E08** | `README.md` final + prints finais do histórico contínuo (`ops.*` e `DESCRIBE HISTORY`) + ensaio de arguição |
| **30/12 (até 12h)** | **Entrega** | Submissão oficial com margem de segurança |
