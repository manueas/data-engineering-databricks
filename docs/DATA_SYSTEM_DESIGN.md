# Data System Design — Gov-BR Finanças Públicas & Macro Lakehouse

**Versão:** 1.0 (Planejamento Aprovado — Nível Pleno+)
**Plataforma Alvo:** Databricks Free Edition (Serverless + Unity Catalog + Delta Lake + Workflows + AI/BI)
**Repositório & Automação:** GitHub + Shift-Left Security + GitHub Actions (CI/CD Autônomo)

---

## 1. Visão Geral & Requisitos do Sistema

### 1.1 Objetivo do Sistema
Prover uma plataforma analítica governada, resiliente e idempotente para cruzar **alocação e execução de recursos federais** (Convênios + Emendas Parlamentares — CGU) com **demografia** (IBGE Localidades/Censo 2022) e **indicadores macroeconômicos** (IPCA Regional IBGE, Dólar PTAX BCB SGS e Expectativas Focus BCB Olinda), respondendo a 5 perguntas executivas de políticas públicas e monitoramento de gargalos.

### 1.2 Requisitos Funcionais (RF)
- **RF-01:** Ingerir 6 endpoints REST (HTTPS 443) cobrindo paginação numérica, paginação OData (`$top`/`$skip`), fatiamento temporal e autenticação via `chave-api-dados`.
- **RF-02:** Persistir JSONs brutos particionados por `entidade/ano=YYYY/mes=MM/dia=DD` em Unity Catalog Volume com `_manifest.json` atômico.
- **RF-03:** Manter camadas Medallion (`Bronze`, `Silver`, `Gold`) em tabelas Delta gerenciadas no Unity Catalog (3 níveis), com carga incremental idempotente (`replaceWhere` na Bronze e `MERGE INTO` com `_record_hash` na Silver).
- **RF-04:** Publicar **Star Schema** (`dim_*`, `fct_*`) e **3 Data Marts pré-agregados** na Gold, validados sob **Write-Audit-Publish (WAP)** e documentados com `COMMENT ON TABLE` e `COMMENT ON COLUMN`.
- **RF-05:** Orquestrar diariamente via Databricks Workflow parametrizado por Widgets, com **Inter-Task Gates** entre todas as camadas e os **5 pilares conceituais de observabilidade** (*Freshness, Volume, Schema, Quality e Lineage/SLA*) consolidados em **4 tabelas Delta** no schema `ops`.

### 1.3 Requisitos Não-Funcionais (RNF) & Metas Operacionais

| Dimensão | Meta / Contrato | Mecanismo de Garantia |
| :--- | :--- | :--- |
| **SLA de Execução** | Concluir em **<= 15 minutos** (esperado: 2–4 min) às 06h00 BRT | `timeout_seconds` por task + `on_duration_warning_threshold_exceeded` + `ops.pipeline_run_audit.sla_met` |
| **Idempotência** | Reexecutar 2x..Nx a mesma janela produz **0 duplicatas** e **0 updates redundantes** | Bronze `replaceWhere(_extraction_date)` + Silver `MERGE INTO` com `_record_hash` + Gold WAP |
| **Freshness (Atualidade)** | Dados atualizados até **D-1** (<= 24h de atraso para fontes diárias) | Agendamento diário `0 0 6 * * ?` (`America/Sao_Paulo`) com janela deslizante `AUTO` (`D-30..D-1`) |
| **RPO / RTO** | **RPO:** 1 dia (Batch D-1) / **RTO:** < 5 min (rollback instantâneo) | Delta Lake Time Travel (`RESTORE TABLE ... TO VERSION AS OF N`) + `VACUUM RETAIN 168 HOURS` |
| **Disponibilidade / Resiliência** | Tolerar falhas transitórias de rede, `429`, `5xx`, códigos não mapeados e queda de dimensões estáticas | `ResilientHTTPClient` + `HTTPStatusPolicy` (catch-all) + `CircuitBreaker` + *Stale Landing Fallback* |
| **Segurança & LGPD** | Zero segredos no Git/Widgets; zero SQL Injection; zero CPF exposto na Gold | `dbutils.secrets.get` + `gitleaks`/`bandit`/`pip-audit` + regex allowlist + masking de CPF na Silver |
| **Custo (FinOps)** | Operar confortavelmente dentro da cota gratuita do Databricks Free Edition | 1 run/dia (~3 min Serverless), `max_concurrent_runs: 1`, skip/fallback para dimensões estáticas |

> [!NOTE]
> **Princípio Databricks-Native First & Estilo de Código:** Priorizamos recursos nativos do Databricks Free Edition (Unity Catalog, Volumes, Delta Lake `MERGE INTO` / `CLUSTER BY` / `OPTIMIZE` / `VACUUM` / Time Travel / `_metadata.file_path`, Widgets, Secrets, `taskValues`, Workflows `environments` / `ALL_DONE`, AI/BI Dashboard e SQL Alerts). Os únicos componentes customizados — ingestão HTTP via `requests` + `ResilientHTTPClient`, motor `DataQualityEngine` (WAP), tabelas Delta `ops.*` e esteira CI/CD no GitHub Actions — existem por ausência de conector REST genérico ou restrições de recursos pagos no Free Edition. Todo código segue estilo natural/humano com docstrings curtas e objetivas (1–2 linhas por classe/método).

---

## 2. Estimativa de Volumetria & Capacidade (Back-of-the-Envelope)

| Entidade | Cadência Real | Volumetria Típica (Janela 30–90d) | Tamanho JSON (Landing) | Tamanho Delta (Silver/Gold) | Crescimento Mensal |
| :--- | :---: | :--- | :---: | :---: | :---: |
| **CGU Convênios** | Diária (D-1) | ~200 – 2.000 registros/trimestre | ~1 – 8 MB | ~0,3 – 2 MB | Baixo (~1–3 MB/mês) |
| **CGU Emendas** | Diária / Anual | ~5.000 – 15.000 registros/ano | ~5 – 15 MB | ~1 – 4 MB | Baixo (~1 MB/mês) |
| **IBGE Municípios** | Anual (estática) | 5.571 municípios (snapshot) | ~4 MB | ~0,5 MB | Quase zero |
| **IBGE População (4714)** | Censitária | 27 UFs (snapshot) | ~15 KB | ~10 KB | Zero |
| **IBGE IPCA (7060)** | Mensal | 17 localidades × N meses | ~50 – 200 KB | ~30 KB | Desprezível |
| **BCB PTAX (SGS 1)** | Dias úteis | ~22 registros/mês (~250/ano) | ~15 KB | ~10 KB | Desprezível |
| **BCB Focus (Olinda)** | Semanal | ~500 – 3.000 registros/trimestre | ~300 KB – 2 MB | ~100 KB | Desprezível |
| **Schema `ops.*`** | Por run diário | ~50 – 100 linhas/run (4 tabelas) | N/A | < 5 MB/ano | Linear mínimo |

> [!NOTE]
> **Decisão de Dimensionamento:** Como o volume total diário é da ordem de dezenas de megabytes, **Liquid Clustering (`CLUSTER BY`)** evita o anti-pattern de criar dezenas de micro-partições físicas (*small files*), mantendo 1–2 arquivos compactos por tabela com leitura acelerada por **Photon** e **BroadcastHashJoin** automático (AQE) nas dimensões.

---

## 3. Arquitetura de Alto Nível (System Context & Containers)

```mermaid
flowchart LR
    subgraph DevSecOps["GitHub (Código, Segurança & CI/CD)"]
        GIT["Git Repo (main protegida + feature/*)"]
        CI["GitHub Actions CI<br/>Ruff + JSON/SQL Contracts + Gitleaks + Bandit + pip-audit + pytest >=80%"]
        CD["GitHub Actions CD<br/>databricks repos update (branch main)"]
    end

    subgraph ExternalAPIs["APIs Externas (HTTPS 443)"]
        CGU["Portal da Transparência CGU<br/>Convênios + Emendas (Auth)"]
        IBGE["IBGE Localidades & SIDRA<br/>Municípios + Pop 4714 + IPCA 7060"]
        BCB["Banco Central do Brasil<br/>SGS PTAX + Olinda Focus (OData)"]
    end

    subgraph Databricks["Databricks Free Edition Serverless (Unity Catalog)"]
        WF["Databricks Workflow (DAG Diário 06h00 BRT)<br/>00 Preflight -> 01 Landing -> Gate1 -> 02 Bronze -> Gate2<br/>-> 03 Silver MERGE -> Gate3 -> 04 Gold Stg -> 05 WAP/Delta -> 06 Smoke -> 07 Audit ALL_DONE"]
        SEC["Databricks Secrets<br/>TRANSPARENCIA_API_KEY"]
        VOL["UC Volume (Landing)<br/>entidade/ano/mes/dia + _manifest.json"]
        MED["Delta Managed Tables<br/>bronze.* | silver.* | gold.* (Star Schema + Marts)"]
        OPS["Observabilidade (5 Pilares em 4 Tabelas)<br/>ops.pipeline_run_audit | ops.layer_step_metrics<br/>ops.api_call_telemetry | ops.data_quality_history"]
        BI["AI/BI Dashboard (Lakeview)<br/>+ Genie Space + SQL Alerts"]
    end

    GIT --> CI --> CD --> WF
    SEC -.-> WF
    CGU & IBGE & BCB --> WF
    WF --> VOL --> MED --> BI
    WF --> OPS --> BI
```

---

## 4. Arquitetura Interna de Software (POO & Desacoplamento)

```mermaid
classDiagram
    class ConfigLoader {
        +load_settings(dbutils, config_dir) PipelineSettings
        +load_api_configs(config_dir) dict~str, APISourceConfig~
        -validate_identifiers()
    }

    class HTTPStatusPolicy {
        +classify(status_code) HTTPStatusAction
        +is_retryable(status_code) bool
    }

    class SlidingWindowRateLimiter {
        +acquire() None
    }

    class CircuitBreaker {
        +state: CLOSED | OPEN | HALF_OPEN
        +before_request(host) None
        +record_success(host) None
        +record_failure(host) None
    }

    class ResilientHTTPClient {
        +preflight_check(url) bool
        +get_json(url, params, headers) Any
        +get_telemetry() APITelemetrySnapshot
    }

    class BaseExtractor {
        <<abstract>>
        +run() ExtractionResult
        +preflight_check() bool
        +extract()* Any
        +validate_payload(payload) None
        +write_to_landing(payload) str
    }

    class BronzeIngestor {
        +ingest_entity(entity, extraction_date) BronzeMetrics
        -quarantine_corrupt_records(df) int
    }

    class SilverUpserter {
        +upsert(sql_path, target_table, merge_keys) MergeMetrics
    }

    class DataQualityEngine {
        +validate(df, dataset_name) DataQualityReport
        +validate_and_export(df, output_dir) DataQualityReport
    }

    class GateRunner {
        +run_gate(stage) GateResult
    }

    class ObservabilityContext {
        +track_step(layer, entity) ContextManager
        +flush_to_ops(writer) None
    }

    class DeltaManager {
        +apply_catalog_comments(table, col_comments) None
        +optimize_and_vacuum(table) None
        +capture_time_travel_audit(table) dict
    }

    ResilientHTTPClient --> HTTPStatusPolicy
    ResilientHTTPClient --> SlidingWindowRateLimiter
    ResilientHTTPClient --> CircuitBreaker
    BaseExtractor --> ResilientHTTPClient
    BaseExtractor --> ConfigLoader
    GateRunner --> DataQualityEngine
    BronzeIngestor --> ObservabilityContext
    SilverUpserter --> ObservabilityContext
    GateRunner --> ObservabilityContext
```

---

## 5. Fluxo de Execução, Fallbacks e Recuperação (Sequence Diagram)

```mermaid
sequenceDiagram
    autonumber
    participant WF as Databricks Workflow (06h00 BRT)
    participant EXT as BaseExtractor + ResilientHTTPClient
    participant API as API Externa (CGU / IBGE / BCB)
    participant UC as Unity Catalog (Volume & Delta)
    participant GATE as GateRunner / DataQualityEngine (WAP)
    participant OPS as ops.* + Alertas

    WF->>EXT: 01_ingestao_landing (widgets + config/apis/*.json + Secrets)
    EXT->>API: GET página N (RateLimiter + CircuitBreaker)
    alt HTTP 429 / 5xx / 520-530 / 200-HTML
        API-->>EXT: Falha transitória
        EXT->>EXT: HTTPStatusPolicy -> Backoff Exponencial + Jitter
        EXT->>API: Retry controlado
    else Dimensão estática indisponível (Circuit OPEN)
        EXT->>UC: Busca último snapshot íntegro (Stale Landing Fallback)
    end
    EXT->>UC: Grava JSON particionado + _manifest.json atômico
    WF->>GATE: gate_01_landing (max_retries=0)
    GATE->>UC: Valida manifest, count > 0, JSON válido
    WF->>UC: 02_bronze (replaceWhere _extraction_date + Quarentena _corrupt_record)
    WF->>GATE: gate_02_bronze (quarentena < 5%, metadados _metadata.file_path OK)
    WF->>UC: 03_silver (Spark SQL + MERGE INTO + _record_hash + PII Masking)
    WF->>GATE: gate_03_silver (0 duplicatas PK, reconciliação, 0 CPFs)
    WF->>UC: 04_gold_staging (Star Schema + 3 Data Marts em staging)
    WF->>GATE: 05_gate4_wap (Schema, Nulls, Ranges, FK Integrity)
    GATE->>UC: Exporta relatórios JSON/CSV (SEMPRE antes do Fail-Fast)
    alt 100% regras CRITICAL aprovadas
        GATE->>UC: Promove Gold Oficial + COMMENT TABLE/COL + OPTIMIZE/VACUUM
        WF->>GATE: 06_smoke_test_bi (5 Queries de Negócio)
    else Falha CRITICAL no WAP
        GATE-->>WF: Lança DataQualityError (Gold Oficial preservada intacta!)
    end
    WF->>OPS: 07_ops_audit_summary (run_if = ALL_DONE) grava ops.* + dispara Alertas se FAILED
```

---

## 6. Contratos Físicos das Camadas (Unity Catalog & Delta Lake)

> **Catálogo padrão `workspace` no Free Edition:** Como o Databricks Free Edition restringe a criação de novos catálogos sem *External Location*, o widget `catalog` utiliza `workspace` como padrão com **5 schemas dedicados** (`landing`, `bronze`, `silver`, `gold`, `ops`), mantendo total portabilidade para catálogos corporativos.

| Camada | Namespace Unity Catalog | Formato & Escrita | Otimização / Retenção | Metadados & Linhagem |
| :--- | :--- | :--- | :--- | :--- |
| **Landing** | `/Volumes/<cat>/landing/raw_apis/<entidade>/ano=YYYY/mes=MM/dia=DD/` | JSON bruto + `_manifest.json` atômico | Particionamento físico por data + TTL `90d` (preserva último snapshot) | `run_id`, `record_count`, `_truncated`, `_is_fallback_data` |
| **Bronze** | `<cat>.bronze.<entidade>` + `bronze._quarantine_corrupt_records` | Delta Managed, `replaceWhere("_extraction_date = ...")` + `mergeSchema=true` | `OPTIMIZE` + `VACUUM RETAIN 720 HOURS` (30d) | `_ingested_at_utc`, `_source_api`, `_source_file` (`_metadata.file_path`), `_run_id`, `_extraction_date` |
| **Silver** | `<cat>.silver.<entidade>` (6 tabelas) + `silver._quarantine_invalid_records` | Delta Managed, **`MERGE INTO`** por PK + `_record_hash` (circuit breaker 10%) | **Liquid Clustering (`CLUSTER BY`)** + `OPTIMIZE` + `VACUUM 720h` | `_record_hash`, `_updated_at_utc`, `_run_id`, mascaramento CPF (LGPD) |
| **Gold** | `<cat>.gold.dim_*`, `fct_*`, `mart_*` (via `*_staging` WAP) | Delta Managed, promoção atômica pós-WAP | **Liquid Clustering (`CLUSTER BY`)** + `OPTIMIZE` + `VACUUM 720h` | `COMMENT ON TABLE` + `ALTER COLUMN COMMENT`, `tipo_referencia_ipca`, `tipo_escopo_geografico` |
| **Ops** | `<cat>.ops.*` (4 tabelas de observabilidade) | Delta Managed, `append` *fail-safe* | `OPTIMIZE` + `VACUUM 720h` | `run_id`, `job_id`, `operationMetrics`, `volume_delta_pct`, `sla_met` |

---

## 7. Segurança & Governança (*Defense in Depth*)

| Camada de Proteção | Ameaça Mitigada | Controle Implementado |
| :--- | :--- | :--- |
| **Repositório Git** | Vazamento de API Keys ou upload de arquivos pesados (`input/`) | `.gitignore` defensivo + `.pre-commit-config.yaml` (`gitleaks`, `check-added-large-files`) + branch `main` protegida |
| **Esteira CI/CD** | Código vulnerável, dependências com CVE ou privilégio excessivo | `permissions: contents: read` + `gitleaks` + `bandit` (SAST) + `pip-audit` (SCA) + `pytest >= 80% cov` |
| **Runtime Databricks** | Exposição de credenciais em notebooks/histórico de jobs | **100% `dbutils.secrets.get`** (proibido em widgets); redação automática de headers sensíveis no logger JSON |
| **Camada SQL** | SQL Injection via widgets (`catalog`, `start_date`) | Regex allowlist (`^[a-zA-Z_][a-zA-Z0-9_]{0,63}$`) em `ConfigLoader` + validação estrita de datas |
| **Dados & LGPD** | Exposição de PII (CPF eventual em `convenente`) | Regra Silver mascara documentos de 11 dígitos (CPF) preservando CNPJs públicos (14 dígitos), auditada no Gate 3 |
| **Catálogo** | Dados órfãos ou mal interpretados por analistas/IA | Unity Catalog 3 níveis + `COMMENT ON TABLE` e `COMMENT ON COLUMN` + instruções semânticas no Genie |

---

## 8. Modos de Falha & Runbook de Recuperação (FMEA)

| Modo de Falha | Como é Detectado | Mitigação Automática | Procedimento de Recuperação (Runbook) |
| :--- | :--- | :--- | :--- |
| **CGU retorna `429` ou `5xx`/`522`** | `HTTPStatusPolicy` + `ops.api_call_telemetry` | `RateLimiter` + Retry com `Retry-After` / Backoff+Jitter + `CircuitBreaker` + `max_retries=2` na task | Se persistir, aguardar normalização da CGU e rodar Workflow com `start_date`/`end_date` da janela perdida (idempotente). |
| **API retorna código não mapeado (`418`, `499`, `999`) ou `200 OK` HTML** | `HTTPStatusPolicy` catch-all + `PayloadGuard` | `200-HTML` retenta; `4xx`/`999` faz Fail-Fast com log estruturado sem loop infinito | Inspecionar `ops.api_call_telemetry` e log sanitizado; ajustar endpoint/parâmetro em `config/apis/*.json` via PR. |
| **IBGE Municípios/População fora do ar** | `CircuitBreaker` + `BaseExtractor` | **Stale Landing Fallback** reutiliza último snapshot íntegro marcando `_is_fallback_data=True` | Nenhuma ação urgente; na próxima execução disponível, o snapshot é renovado automaticamente. |
| **Registro JSON corrompido ou fora do schema na origem** | Bronze `_corrupt_record` + `SchemaRule` (`gate_02_bronze`) + Quarentena Silver (`_quarantine_invalid_records`) | JSON malformado vai para `bronze._quarantine_corrupt_records`; PK nula / valor negativo na Silver vai para `silver._quarantine_invalid_records` com *circuit breaker* de `10%` | Consultar as tabelas de quarentena filtrando por `_run_id`, corrigir contrato/origem e reprocessar o período (`replaceWhere`). |
| **Regra de negócio com bug publicada ou anomalia na Gold** | Gate 4 WAP + `VolumeAnomalyDetector` + `ops.data_quality_history` | WAP bloqueia publicação se regra `CRITICAL` falhar (Gold anterior permanece intacta) | Se necessário rollback pós-publicação: executar `RESTORE TABLE <cat>.gold.<tabela> TO VERSION AS OF <N>` (RTO < 5 min). |
| **Job falha no meio do DAG** | `07_ops_audit_summary` (`run_if="ALL_DONE"`) + Email/SQL Alert | `ops.pipeline_run_audit` registra `status='FAILED'` e `failed_task` | Usar **Repair & Rerun** do Databricks Workflow a partir da task falha (todas as etapas são idempotentes). |

---

## 9. Estratégia de Cadência, Lookback & CDC em 2 Níveis

Para equilibrar **freshness**, **SLA (< 15 min)** e **zero write amplification** sobre APIs REST sem log transacional:

- **Janelas de Lookback por Volatilidade (`ADR-016`):** `convenios` e `bcb_ptax` usam `D-7..D-1` (cobre fins de semana, feriados e atrasos SIAFI sem estourar 500 páginas); `bcb_focus` usa `D-14..D-1` com `$filter=Indicador eq 'IPCA'` (2 boletins semanais); `ibge_ipca` usa `M-2..M` (captura divulgação mensal por volta do dia 10); `emendas` varre o ano fiscal corrente (`YYYY`).
- **Dados de Baixa Frequência (`refresh_cadence_days` — `ADR-017`):** `ibge_municipios` (TTL `30d`) e `ibge_populacao` (TTL `90d`) pulam chamadas HTTP e reescritas na Bronze em `load_mode=incremental` quando já há snapshot válido dentro do TTL; `load_mode=full` força atualização.
- **CDC em 2 Níveis (`ADR-017`):**
  1. **Borda Externa (Hash-Diff CDC):** `MERGE INTO` na Silver com `_record_hash` (SHA-256) atualiza apenas linhas modificadas.
  2. **Lakehouse Interno (Delta CDF):** `delta.enableChangeDataFeed = true` (retenção 30d) em todas as tabelas Silver expõe `insert`, `update_preimage`, `update_postimage` e `delete` via `table_changes()`.
