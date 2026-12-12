# Plano de Implementação — Gov-BR Finanças Públicas & Macro Lakehouse (Databricks Free Edition)

## 1. Objetivo e Problema de Negócio

Construir um pipeline de Engenharia de Dados **end-to-end, resiliente, idempotente e governado** no **Databricks Free Edition (Serverless + Unity Catalog + Delta Lake + Workflows)**, evoluindo a arquitetura do projeto anterior (`gov-br-convenios-pipeline`) para um patamar **Nível Pleno+** em complexidade de dados, engenharia de software (POO, SOLID, desacoplamento, testabilidade) e governança Lakehouse (Star Schema, `MERGE INTO`, Time Travel, `OPTIMIZE`/`VACUUM`, `COMMENT ON TABLE/COLUMN` e Write-Audit-Publish).

### Pergunta Principal de Negócio
> *"Como os recursos federais alocados via Convênios e Emendas Parlamentares estão sendo distribuídos e efetivamente executados nas UFs e regiões do Brasil em relação à população, à inflação regional realizada (IPCA), às expectativas macroeconômicas de mercado (Focus) e ao câmbio (Dólar PTAX), e onde se concentram os maiores gargalos de execução e erosão inflacionária?"*

### 5 Perguntas Táticas Respondidas pela Camada Gold (Mínimo exigido: 4)
1. **Equidade Regional (*Per Capita*):** Quais UFs e regiões recebem mais e menos recursos federais (Convênios + Emendas) por habitante?
2. **Eficiência e Gargalos de Execução:** Qual a taxa de liberação ponderada (`valor_liberado / valor_global`) por Ministério/Órgão Máximo e tipo de instrumento jurídico, e onde estão os convênios parados (0% liberado)?
3. **Impacto Macroeconômico e Erosão Inflacionária:** Qual o valor dos repasses em Dólar (PTAX), qual o cenário inflacionário regional (IPCA realizado vs. expectativa Focus do mercado) e qual a perda estimada por erosão inflacionária nos saldos pendentes?
4. **Convênios vs. Emendas Parlamentares:** Como se compara o perfil de execução orçamentária entre Convênios e Emendas Parlamentares por função de governo e região/UF?
5. **Concentração e Recorrência:** Quais convenentes e órgãos concentram maior recorrência e fatia acumulada dos recursos (via SQL *Window Functions* — Pareto/ranking)?

---

## 2. User Review Required

> [!IMPORTANT]
> **Credencial da API do Portal da Transparência (CGU) — Segurança Estrita:**
> A API da CGU exige o header `chave-api-dados`. No Databricks Free Edition, ela será lida **exclusivamente via Databricks Secrets** (`dbutils.secrets.get(scope, key)`). **Nunca** aceitaremos API Key via Widget texto-plano (que ficaria exposta no histórico do Workflow), e **nenhuma chave será versionada no Git**. O `os.getenv` será usado apenas nos testes unitários locais/CI.

> [!NOTE]
> **Particularidades do Databricks Free Edition (Serverless) incorporadas ao desenho:**
> - **100% Unity Catalog (3 níveis):** `<catalog>.<schema>.<table>` e `/Volumes/<catalog>/<schema>/<volume>/...` (zero dependência de `/dbfs/` legado ou Hive Metastore).
> - **Serverless Environment Spec:** dependências Python declaradas no bloco `environments` do `workflows/gov_br_lakehouse_job.json` (eliminando `%pip install` repetido por notebook).
> - **Liquid Clustering (`CLUSTER BY`):** padrão moderno de otimização Delta no Serverless, **sem** misturar com `PARTITION BY` ou `ZORDER BY` (que são mutuamente exclusivos).
> - **Metadados Serverless-safe:** uso de `_metadata.file_path` (e não `input_file_name()`, depreciado em Serverless/UC) para rastreabilidade do arquivo de origem na Bronze.
> - **Agendamento Contínuo (`UNPAUSED`):** Batch Diário às **06h00 BRT** (`0 0 6 * * ?`, `America/Sao_Paulo`) com modo de janela deslizante `AUTO` (`D-30` até `D-1`), acumulando execuções verdes reais e histórico de Time Travel até a entrega (**30/12/2026 - 12h**).

### 2.2 Padrão de Código (Estilo Humano) & Matriz Nativo Databricks vs. Customizado
- **Docstrings e Escrita Humana:** toda classe e método terá docstring objetiva (1–2 linhas dizendo claramente para que serve), sem verborragia; comentários no código explicam apenas o *porquê* de regras não óbvias.
- **Databricks-Native First:** tudo que existe nativamente no Databricks Free Edition será usado de forma nativa; os poucos componentes customizados abaixo são justificados explicitamente em toda a documentação:

| Capacidade | Abordagem no Projeto | Nativo Databricks? | Justificativa (quando customizado) |
| :--- | :--- | :---: | :--- |
| Armazenamento, Governança, Upsert, Otimização, Time Travel, Orquestração, Segredos, BI e Alertas | Unity Catalog (3 níveis + Volumes + `COMMENT`), Delta (`MERGE INTO`, `CLUSTER BY`, `OPTIMIZE`, `VACUUM`, `VERSION AS OF`, `_metadata.file_path`), Widgets, Secrets, `taskValues`, Workflows (`environments`, `run_if: ALL_DONE`), AI/BI Dashboard, SQL Alerts | **Sim (100% Nativo)** | — |
| Ingestão REST + Resiliência HTTP | `requests` + `ResilientHTTPClient` / `HTTPStatusPolicy` / `CircuitBreaker` | **Não (Python)** | Databricks não possui conector nativo genérico para APIs REST governamentais com paginação mista, fatiamento mensal e política catch-all de códigos numéricos; `requests` é padrão da indústria. |
| Quality Gates & WAP | `DataQualityEngine` + `GateRunner` em Python/Spark SQL | **Não (Custom)** | No Free Edition Serverless, Lakeflow DLT *Expectations* tem restrições de licença/orquestração; o motor POO em Python permite exportar relatórios JSON/CSV antes do fail-fast e testar regras unitariamente no CI. |
| Observabilidade (`ops.*`) | 4 tabelas Delta no schema `ops` + `VolumeAnomalyDetector` | **Híbrido (Delta Nativo + Lógica Python)** | Lakehouse Monitoring e System Tables têm limitações no Free Edition; tabelas Delta próprias em `ops.*` entregam observabilidade 100% consultável no AI/BI Dashboard sem custo extra. |
| CI/CD & Segurança Shift-Left | GitHub Actions (`ruff`, `gitleaks`, `bandit`, `pip-audit`, `pytest`) + `pre-commit` | **Não (GitHub)** | Esteira de CI/CD e *secret scanning* pertencem à camada de repositório Git antes do deploy no Databricks Git Folder. |

---

## 2.1 Auditoria de Reaproveitamento (`gov-br-convenios-pipeline`)

Após inspeção direta do código-fonte de `https://github.com/manueas/gov-br-convenios-pipeline.git`, definimos exatamente o que será **reaproveitado**, **evoluído** e **descartado**:

| Módulo / Artefato no Repo Anterior | Decisão | Justificativa Técnica (Engenharia de Software & Dados) |
| :--- | :---: | :--- |
| `RateLimiter` (`src/core/http_client.py`) | **Reaproveitar** | Implementação thread-safe limpa (reserva slot sob `Lock`, executa `sleep` fora do lock, injeta `time_fn`/`sleep_fn` para testes rápidos). |
| `build_monthly_windows` (CGU) & `build_year_month_periods` + chunk 12m (IBGE) | **Reaproveitar** | Lógica temporal já testada contra os limites reais das APIs da CGU e IBGE SIDRA. |
| Regras SQL defensivas (`sql/silver/01..04` e `sql/gold/01..03`) | **Reaproveitar + Expandir** | Já tratam anomalias reais descobertas em produção (inversão `uf.sigla ↔ uf.nome` da CGU, datas mistas ISO/BR, triplo `LATERAL VIEW EXPLODE` + `MAP` no IBGE, fallback `REGIONAL_UF → NACIONAL_FALLBACK`). Serão expandidas para incluir **Emendas**, **BCB Focus** e **Star Schema (`dim_*` + `fct_*`)**. |
| `DataQualityEngine` & `rules.py` (`src/quality/`) | **Reaproveitar + Expandir** | Padrão POO + WAP + export JSON/CSV antes do fail-fast é excelente. Adicionaremos `ReferentialIntegrityRule` (para FKs do Star Schema) e adaptação para gravar direto no Unity Catalog Volume. |
| `SQLTransformer` (`src/transformers/sql_runner.py`) | **Reaproveitar + Evoluir** | Enxuto e limpo; evoluiremos para suportar templates parametrizados (`${catalog}`, `${schema_*}`) além de views temporárias. |
| `ResilientHTTPClient` & `exceptions.py` & `logger.py` | **Evoluir** | Antes cobria apenas `200` e `{408, 429, 500, 502, 503, 504}`. Evoluiremos com `http_policy.py` (catch-all para todos os códigos numéricos não mapeados + CDN `520`–`530`), `CircuitBreaker`, PayloadGuard (200-OK HTML/WAF/BOM/erro embutido), redação de segredos e `run_id`. |
| `BaseExtractor` & Extratores | **Evoluir** | Evoluir de 21 linhas para Template Method completo (pre-flight HTTPS 443, hash SHA-256 anti-loop de paginação, `_manifest.json` atômico, *stale fallback*) + novos extratores (**CGU Emendas** e **BCB Olinda Focus OData**). |
| `PipelineSettings` (`src/config/settings.py`) | **Evoluir** | Sair de `.env` único com URLs hardcoded para **3 camadas**: `config/apis/*.json` + `dbutils.widgets` + `dbutils.secrets.get`. |
| `DatabricksStorageAdapter` (`src/loaders/storage.py`) | **Evoluir** | Evoluir Landing plana para particionamento `entidade/ano=YYYY/mes=MM/dia=DD`, adicionar `_metadata.file_path` + quarentena `_corrupt_record` na Bronze, trocar overwrite da Silver por **`MERGE INTO` idempotente**, adicionar **`COMMENT ON COLUMN`**, **`OPTIMIZE`/`VACUUM`** e **Time Travel**. |
| `notebooks/` & `workflows/convenios_pipeline_job.json` | **Evoluir** | Adicionar `dbutils.widgets` em todos os notebooks e `job_parameters` encadeados no Workflow DAG Serverless. |
| `LocalStorageAdapter`, `parquet_loader.py`, `spark_factory.py` (local), `run.sh`, `output/*.parquet` | **Descartar** | Peso morto para o escopo 100% Databricks Free Edition; descartar simplifica o projeto e permite que `pytest` rode em < 2s sem exigir Java 17/PySpark local. |

---

## 3. Fontes de Dados (Evolução em Complexidade — 3 Domínios, 6 Endpoints)

| # | Domínio | API / Endpoint (HTTPS 443) | Auth | Paginação / Recorte | Complexidade Estrutural (JSON) | Papel no Star Schema |
| :-: | :--- | :--- | :---: | :--- | :--- | :--- |
| **1** | **Finanças Públicas** | **CGU — Convênios**<br>`/api-de-dados/convenios` | `chave-api-dados` | Paginação (`pagina=1..N`) + Fatiamento mensal (`dataInicial`/`dataFinal`, limite 31 dias) | Aninhamento **4 níveis**: `unidadeGestora -> orgaoVinculado -> orgaoMaximo`, `municipio -> uf`, `subfuncao -> funcao`, `convenente`, `tipoInstrumento`. | Fato Principal (`fct_convenios`) |
| **2** | **Finanças Públicas** | **CGU — Emendas Parlamentares**<br>`/api-de-dados/emendas` | `chave-api-dados` | Paginação (`pagina=1..N`) + Filtro por `ano` / `funcao` | Estrutura fiscal aninhada + valores monetários em formato BR (`"1.234,56"`) exigindo normalização e *upsert* por código da emenda. | Fato Complementar (`fct_emendas`) |
| **3** | **Geografia** | **IBGE — Localidades (Municípios)**<br>`/api/v1/localidades/municipios` | Pública | Snapshot completo (com suporte a *stale fallback* se indisponível) | Aninhamento **4–5 níveis**: `microrregiao -> mesorregiao -> UF -> regiao` e `regiao-imediata -> regiao-intermediaria -> UF`. | Dimensão Geográfica (`dim_geografia`) |
| **4** | **Demografia** | **IBGE SIDRA — População (Censo 2022)**<br>`/api/v3/agregados/4714/periodos/2022/variaveis/93` | Pública | Parâmetro `localidades=N3[all]` | Arrays aninhados multinível (`resultados[] -> series[] -> localidade` + mapa dinâmico `serie{ano: valor}`). | Enriquecimento `dim_geografia` |
| **5** | **Inflação Regional** | **IBGE SIDRA — IPCA Regional (Tab. 7060)**<br>`/api/v3/agregados/7060/periodos/{YYYYMM}/variaveis/63` | Pública | Chunking automático a cada 12 períodos (`YYYYMM\|...`) | **Triplo `LATERAL VIEW EXPLODE`** + conversão `FROM_JSON(TO_JSON(...), 'MAP<STRING,STRING>')` + tratamento `'...'`/`'-'` + fallback `REGIONAL_UF` → `NACIONAL_FALLBACK`. | Dimensão Macro (`dim_macro_mensal`) |
| **6** | **Macroeconomia** | **BCB — SGS Série 1 (PTAX) & Olinda Focus**<br>• `/dados/serie/bcdata.sgs.1/dados`<br>• `/olinda/servico/Expectativas/versao/v1/odata/ExpectativaMercadoMensais` | Pública | **SGS:** Recorte temporal (`dataInicial`/`dataFinal`)<br>**Olinda:** Paginação **OData** (`$top`, `$skip`, `$filter`, `$orderby`) | **SGS:** Lista JSON diária (dias úteis) agregada mensalmente.<br>**Olinda:** Envelope OData `{ "@odata.context": ..., "value": [...] }` com séries de expectativas de IPCA/Câmbio. | Dimensão Macro (`dim_macro_mensal`) |

---

## 4. Arquitetura End-to-End & DAG com Testes entre Tasks (Inter-Task Gates)

```mermaid
flowchart TD
    T0["00_preflight_ops<br/>UC Schemas/Volumes + Secret Check + HTTPS 443"]
    T1["01_ingestao_landing<br/>6 APIs -> UC Volume ano/mes/dia + _manifest.json<br/>(max_retries=2)"]
    G1{{"GATE 1: gate_01_landing<br/>Manifest íntegro, count>0, JSON válido<br/>(max_retries=0, Fail-Fast)"}}
    T2["02_camada_bronze<br/>replaceWhere(_extraction_date) + mergeSchema<br/>+ _metadata.file_path + Quarentena _corrupt_record"]
    G2{{"GATE 2: gate_02_bronze<br/>6 tabelas >0, quarentena <5%, metadados OK<br/>(max_retries=0, Fail-Fast)"}}
    T3["03_camada_silver_upsert<br/>Spark SQL + MERGE INTO + _record_hash<br/>+ Liquid Clustering + Masking PII/LGPD"]
    G3{{"GATE 3: gate_03_silver<br/>0 duplicatas PK, schema, reconciliação, 0 CPFs expostos<br/>(max_retries=0, Fail-Fast)"}}
    T4["04_camada_gold_staging<br/>Star Schema (dim_* + fct_*) + 3 Data Marts em staging"]
    T5{{"05_gate4_wap_publish_governanca<br/>DataQualityEngine + FK Integrity + Export JSON/CSV<br/>-> Promote Gold -> COMMENT TABLE/COL -> OPTIMIZE/VACUUM -> Time Travel"}}
    T6["06_smoke_test_bi<br/>GATE 5: Smoke Test das 5 Queries de Negócio do Dashboard"]
    AUD["07_ops_audit_summary<br/>run_if = ALL_DONE<br/>Registra status/métricas em ops.pipeline_run_audit"]

    T0 --> T1 --> G1 --> T2 --> G2 --> T3 --> G3 --> T4 --> T5 --> T6
    T6 --> AUD
    T0 -.->|"Falha"| AUD
    G1 -.->|"Falha"| AUD
    G2 -.->|"Falha"| AUD
    G3 -.->|"Falha"| AUD
    T5 -.->|"Falha"| AUD
```

### 4.1 Estratégia de Periodicidade & Execução Contínua à Prova de Erros
- **Agendamento Recomendado (`UNPAUSED`):** **Batch Diário às 06h00 BRT** (`quartz_cron_expression: "0 0 6 * * ?"`, `timezone_id: "America/Sao_Paulo"`).
  - *Por que 06h00 BRT?* Evita janelas de manutenção de APIs governamentais (00h–04h), garante fechamento D-1 da CGU/BCB e consome apenas ~2–4 min/dia de Serverless — acumulando histórico real de execuções verdes e versões Delta até a apresentação.
- **Janela Dinâmica `AUTO`:** quando `start_date=AUTO` e `end_date=AUTO`, resolve automaticamente `D-30` até `D-1`, capturando atualizações reais todo dia (enquanto `start_date`/`end_date` explícitos permitem backfill determinístico).
- **Proteções Operacionais do Workflow:** `max_concurrent_runs: 1`, `timeout_seconds` por task, `max_retries: 2` apenas na ingestão (rede), `max_retries: 0` nos Gates (Fail-Fast imediato), alertas nativos (`email_notifications` em `on_failure` e `on_duration_warning_threshold_exceeded`) e task final `07_ops_audit_summary` com **`run_if: "ALL_DONE"`** consolidando telemetria via `dbutils.jobs.taskValues` no schema **`ops`**.

### 4.2 Arquitetura de Observabilidade (5 Pilares Conceituais Consolidados em 4 Tabelas Delta no Schema `ops`)

Em vez de depender de ferramentas pagas externas, o projeto implementa os **5 pilares conceituais de Data Observability** (*Freshness, Volume, Schema, Quality e Lineage/SLA*) **consolidados em 4 tabelas Delta no schema `ops`** do Unity Catalog + logs estruturados em JSON com `run_id` e redação automática de segredos:

| Tabela Delta (`ops.*`) | Pilar de Observabilidade | Granularidade & Métricas Coletadas |
| :--- | :--- | :--- |
| **`ops.pipeline_run_audit`** | **Pipeline Health & SLA** | 1 linha/run: `run_id`, `job_id`, `started_at_utc`, `finished_at_utc`, `duration_sec`, `status` (`SUCCESS`/`FAILED`), `failed_task`, `load_mode`, `window_start`, `window_end`, `dq_passed_pct`, `sla_met` (`duration_sec <= 900`). |
| **`ops.layer_step_metrics`** | **Volume, Freshness & Linhagem** | 1 linha/`(run_id, layer, entity)`: `rows_in`, `rows_out`, `rows_quarantined`, `merge_inserted`, `merge_updated` (lidos do `DESCRIBE HISTORY` / `operationMetrics`), `volume_delta_pct` (vs. média móvel dos últimos 7 runs → **detecção de anomalia de volume**), `data_freshness_hours`, `duration_ms`. |
| **`ops.api_call_telemetry`** | **Saúde de APIs Externas** | 1 linha/`(run_id, entity)`: `total_requests`, `retry_count`, `http_429_count`, `http_5xx_count`, `unmapped_status_codes`, `circuit_breaker_opened`, `avg_latency_ms`, `max_latency_ms`, `pages_fetched`, `is_truncated`, `is_stale_fallback`. |
| **`ops.data_quality_history`** | **Schema, Qualidade & Drift** | Histórico tabular de todas as regras executadas nos **Gates 1–5 e WAP Gold** (`run_id`, `gate_stage`, `dataset_name`, `rule_name`, `severity`, `passed`, `metric_value`, `threshold`, `details`, `executed_at_utc`), complementando os relatórios JSON/CSV no Volume UC. |

- **Detecção Proativa de Anomalias (`VolumeAnomalyDetector`):** compara o volume de cada camada com a média móvel das últimas 7 execuções em `ops.layer_step_metrics`, emitindo alerta `WARNING` em quedas > 50% ou picos > 300% (e `CRITICAL` em 0 linhas).
- **Alertas Nativos Databricks:** `email_notifications` no Workflow (`on_failure` / `on_duration_warning_threshold_exceeded`) + **Databricks SQL Alerts** sobre `ops.pipeline_run_audit` e `ops.data_quality_history`.

---

## 5. Engenharia de Resiliência de APIs — Matriz de Fallbacks (Comuns e Incomuns)

Baseado em engenharia de software defensiva e nos padrões do `ResilientHTTPClient`, o módulo `src/core/http_client.py` + `src/extractors/base.py` tratará **todos** os cenários abaixo de forma configurável e coberta por testes unitários (`pytest`):

| Categoria | Cenário de Falha | Comum / Incomum | Estratégia de Fallback Implementada |
| :--- | :--- | :---: | :--- |
| **Rate Limit** | HTTP `429 Too Many Requests` | Comum | Respeita header `Retry-After` (suportando tanto segundos inteiros quanto data HTTP `RFC 7231`), aplica backoff exponencial + jitter e reduz janela do `RateLimiter` local (Token Bucket). |
| **Instabilidade** | HTTP `500`, `502`, `503`, `504` | Comum | Retry com Exponential Backoff + Full/Decorrelated Jitter (`min(cap, base * factor**attempt) * uniform(0.8, 1.2)`). |
| **Rede / Socket** | `ConnectTimeout`, `ReadTimeout`, `ConnectionError`, `ChunkedEncodingError`, `SSLError` | Comum | Retry controlado com timeout separado `(connect_timeout, read_timeout)`; pre-flight HTTPS 443 falha rápido (*Fail-Fast*) se houver bloqueio de rede/egress no Databricks Free Edition. |
| **Autenticação** | HTTP `401 Unauthorized` / `403 Forbidden` | Comum | **Não faz retry cego** (evita bloqueio de IP/chave). Lança `APIAuthError` imediatamente com mensagem clara (sem vazar o token no log — *Secret Redaction*). |
| **Falha Permanente** | HTTP `400`, `404`, `422` | Comum | Não retenta (exceto `408 Request Timeout`). Registra URL sanitizada e parâmetros, lançando `APIRequestError` ou tratando `404` vazio em janelas sem movimento quando configurado. |
| **Cascata / Outage** | API fora do ar por minutos | Incomum | **Circuit Breaker por host** (`CLOSED` → `OPEN` após N falhas consecutivas → `HALF_OPEN` após cooldown), evitando que o Job Serverless fique travado consumindo tempo indefinidamente. |
| **Falso 200 OK** | API retorna HTTP `200` com HTML de manutenção/WAF/Cloudflare ou texto puro | Incomum | Validação de `Content-Type` + tentativa segura de `json.loads`; se o corpo começar com `<html`/`<!DOCTYPE`, classifica como falha transitória (`APIInvalidPayloadError`) elegível a retry. |
| **Corpo Vazio / BOM / Encoding** | HTTP `200` com corpo `""`, `"null"`, UTF-8 BOM (`\ufeff`) ou charset `latin-1`/`iso-8859-1` incorreto | Incomum | Strip de BOM, fallback de decodificação (`utf-8-sig` → `latin-1`), tratamento explícito de corpo vazio/null como lista vazia ou erro de payload conforme contrato do extrator. |
| **JSON Não-Padrão / Tipo Raiz Inesperado** | Payload contém `NaN`/`Infinity`, ou retorna `{ "error": "..." }` em vez de `list` | Incomum | Validação de tipo raiz esperado (`list` vs `dict`) e inspeção de chaves de erro conhecidas (`error`, `mensagem`, `fault`) antes de aceitar a página. |
| **Loop Infinito de Paginação** | API ignora `pagina`/`$skip` e devolve a mesma página repetidamente ou cursor circular | Incomum | Cálculo de **hash SHA-256 do conteúdo da página**; se `page_hash == prev_page_hash`, interrompe o loop imediatamente com log de alerta (`WARNING`), evitando loop infinito e duplicação massiva. |
| **Truncamento Silencioso** | Paginação atinge `max_pages` ou recorte de datas excede limite da API | Incomum | Fatiamento automático de janelas (31 dias CGU, 12 meses IBGE, 1 ano BCB) + flag `_truncated: true` no `_manifest.json` e log `WARNING` explícito. |
| **Escrita Parcial / Corrompida** | Job falha na página 7 de 10 e deixa JSON truncado na Landing | Incomum | **Staging + Manifest Atômico:** extração grava páginas em arquivo temporário/staging e só grava o `_manifest.json` de conclusão ao final; Bronze lê arquivos válidos e isola eventuais registros malformados via `_corrupt_record` em tabela de quarentena (`bronze._quarantine_corrupt_records`). |
| **Indisponibilidade de Dimensão Auxiliar** | API de baixa volatilidade (ex.: IBGE Municípios/População) fora do ar no dia da execução | Incomum | **Stale Landing Fallback (Opcional/Configurável):** se `allow_stale_fallback=True` e existir partição anterior válida no Volume UC, reutiliza o último snapshot íntegro marcando `_is_fallback_data=True` no manifest e no log de auditoria. |

### 5.1 Política Determinística para Códigos Numéricos HTTP (Mapeados e Não Mapeados)

Para garantir que **nenhum retorno numérico de API** fique sem tratamento ou cause comportamento indefinido, `src/core/http_policy.py` implementa uma política explícita + *catch-all* por classe (`HTTPStatusAction`: `SUCCESS`, `EMPTY_SUCCESS`, `RETRY`, `FAIL_FAST_AUTH`, `FAIL_FAST_CLIENT`, `FAIL_FAST_REDIRECT`, `FAIL_FAST_UNEXPECTED`):

| Faixa / Código | Exemplos | Ação Padrão | Comportamento & Auditoria |
| :--- | :--- | :--- | :--- |
| **`200`, `201`** | OK / Created | `SUCCESS` | Valida `Content-Type`, BOM/charset, JSON válido e eventual código de erro numérico *embutido* no JSON (ex.: `{"status": 500}`). |
| **`204`, `205`, `304`** | No Content / Not Modified | `EMPTY_SUCCESS` | Retorna lista/objeto vazio sem quebrar o parser JSON; registra evento estruturado. |
| **`206`** | Partial Content | `RETRY` (ou `WARNING`) | Trata resposta truncada/parcial com log `WARNING` e retentativa controlada. |
| **Qualquer `2xx` não mapeado** | `202`, `203`, `207`, `299` | `SUCCESS` defensivo | Loga `WARNING (unmapped_2xx_status)`, tenta parse seguro de JSON; se vazio ou inválido, lança `APIInvalidPayloadError`. |
| **Qualquer `3xx` não seguido/não mapeado** | `300`, `301`, `302`, `307`, `308` (loop ou cross-host) | `FAIL_FAST_REDIRECT` | Interrompe com `APIRedirectError` (protege contra loops de redirecionamento e vazamento de header `chave-api-dados` para outro domínio). |
| **`401`, `403`** | Unauthorized / Forbidden | `FAIL_FAST_AUTH` | Lança `APIAuthError` imediato (zero retry, redação de segredos). |
| **`408`, `425`, `429`** | Timeout / Too Early / Rate Limit | `RETRY` | Respeita `Retry-After` (segundos ou HTTP-date) + backoff exponencial + jitter. |
| **`400`, `404`, `405`, `406`, `410`, `413`, `414`, `415`, `422`, `451`** | Erros permanentes de cliente | `FAIL_FAST_CLIENT` | Zero retry (com exceção configurável `allow_404_empty=True` por endpoint). |
| **Qualquer `4xx` não mapeado** | `402`, `409`, `418`, `423`, `499` | `FAIL_FAST_UNEXPECTED` | **Nunca faz retry infinito.** Loga `status_code`, `reason`, URL sanitizada e trecho truncado do body; lança `APIUnexpectedStatusError(category="4xx_unmapped", retryable=False)`. |
| **`500`, `502`, `503`, `504`, `507`, `509`, `520`–`530`, `598`, `599`** | Servidor / Proxy / Cloudflare / Nginx | `RETRY` | Backoff exponencial + jitter + incrementa contador do `CircuitBreaker`. |
| **`501`, `505`** | Not Implemented / HTTP Version | `FAIL_FAST_CLIENT` | Erro estrutural permanente do servidor; falha imediata sem desperdiçar retentativas. |
| **Qualquer `5xx` não mapeado** | `506`, `510`, `511`, `540` | `RETRY` limitado | Trata conservadoramente como transitório com teto de retentativas + `CircuitBreaker`; se esgotar, lança `APIUnexpectedStatusError(category="5xx_unmapped", retryable=True)`. |
| **Códigos exóticos (`< 100` ou `>= 600`)** | `0`, `999` (WAF/bloqueio proprietário) | `FAIL_FAST_UNEXPECTED` | Fail-fast imediato com `APIUnexpectedStatusError(category="non_standard", retryable=False)` e log completo para diagnóstico. |

---

## 5.2 Arquitetura de Parametrização: JSON Config-as-Code + Databricks Widgets + Secrets

Para equilibrar **elegância, manutenibilidade e atendimento explícito ao edital (Seção 3.6 — Widgets no Workflow)**, adotaremos **Configuração em 3 Camadas com Precedência Clara**:

1. **Camada 1 — Configuração Estrutural das APIs em JSON (`config/apis/*.json` — Config-as-Code):**
   - Arquivos JSON separados por domínio (`config/apis/cgu.json`, `config/apis/ibge.json`, `config/apis/bcb.json`), versionados no Git e validados por dataclasses tipadas (`APISourceConfig`).
   - Guarda tudo que é **estrutural/estático da API**: `base_url`, `endpoint`, `pagination_type` (`page_number` | `odata_skip` | `none`), `page_param`, `default_query_params`, `chunk_strategy` (`monthly` | `periods_12` | `yearly` | `none`), `rate_limit_per_min`, `timeout_seconds`, `max_retries`, `allow_stale_fallback`, `allow_404_empty`, `expected_root_type`.
   - *Vantagem:* Evita poluir a UI do Databricks com 30+ widgets técnicos; adicionar um novo endpoint não exige alterar código de notebook.

2. **Camada 2 — Parâmetros Dinâmicos de Execução via Databricks Widgets (`dbutils.widgets` / Workflow `job_parameters`):**
   - Apenas os **parâmetros operacionais de execução** ficam expostos como Widgets no notebook e no Databricks Workflow:
     - `catalog` (padrão: `workspace`)
     - `start_date` (ex.: `01/01/2025`)
     - `end_date` (ex.: `31/03/2025`)
     - `load_mode` (`incremental` | `full`)
     - `entities` (ex.: `all` ou lista separada por vírgula `convenios,emendas,ibge_ipca`)
     - `max_pages_override` (opcional; sobrescreve o padrão do JSON para execuções de teste/backfill)
     - `run_id` (injetado pelo Workflow `{{job.run_id}}` ou UUID automático)

3. **Camada 3 — Credenciais via Databricks Secrets (`dbutils.secrets.get`):**
   - Segredos como `TRANSPARENCIA_API_KEY` **nunca** entram nos arquivos `.json` nem em widgets texto-plano; são resolvidos exclusivamente em tempo de execução via `dbutils.secrets.get(scope, key)` (ou `os.getenv` em testes locais).

```text
config/apis/*.json (defaults estruturais)
        │
        ▼  merge + validação (ConfigLoader)
dbutils.widgets / Workflow job_parameters (overrides de execução)
        │
        ▼  injeção segura em runtime
dbutils.secrets.get() (credenciais)
        │
        ▼
PipelineSettings + dict[str, APISourceConfig] (imutáveis e tipados)
```

---

## 6. Modelagem de Dados (Unity Catalog & Star Schema na Gold)

Organização nativa em 3 níveis no Unity Catalog (parametrizável via widget `catalog`, com valor padrão **`workspace`**):
> **Justificativa do catálogo padrão `workspace` (registrar também no `README.md`):** No Databricks Free Edition, a criação de novos catálogos é tipicamente restrita por exigir *External Location* / privilégios de *Metastore Admin*. Por isso, adotar `workspace` como valor padrão — organizando o projeto em **5 schemas dedicados** (`landing`, `bronze`, `silver`, `gold` e `ops`) — é a estratégia mais segura e portável, mantendo 100% de parametrização via widget `catalog` caso o avaliador execute em um workspace corporativo com catálogo próprio.
- **Landing Volume:** `/Volumes/<catalog>/landing/raw_apis/<entidade>/ano=YYYY/mes=MM/dia=DD/`
- **Schema `bronze`:** `convenios_raw`, `emendas_raw`, `ibge_municipios_raw`, `ibge_populacao_raw`, `ibge_ipca_raw`, `bcb_ptax_raw`, `bcb_focus_raw`, `_quarantine_corrupt_records`
- **Schema `silver`:** `convenios`, `emendas`, `ibge_localidades_pop`, `ibge_ipca_regional`, `bcb_dolar_mensal`, `bcb_focus_mensal` (todas com carga incremental idempotente via **`MERGE INTO`**)
- **Schema `gold` (Star Schema + Data Marts Analíticos):**

```mermaid
erDiagram
    DIM_TEMPO ||--o{ FCT_CONVENIOS : "sk_tempo (ano_mes)"
    DIM_GEOGRAFIA ||--o{ FCT_CONVENIOS : "sk_geografia (sigla_uf)"
    DIM_ORGAO ||--o{ FCT_CONVENIOS : "sk_orgao (codigo_orgao_maximo)"
    DIM_MACRO_MENSAL ||--o{ FCT_CONVENIOS : "ano_mes + sigla_uf"

    DIM_TEMPO ||--o{ FCT_EMENDAS : "ano"
    DIM_GEOGRAFIA ||--o{ FCT_EMENDAS : "sigla_uf"

    DIM_TEMPO {
        int ano_mes PK
        int ano
        int mes
        int trimestre
        string ano_mes_label
    }
    DIM_GEOGRAFIA {
        string sigla_uf PK "27 UFs + BR, EX, RG, NI (Kimball)"
        string nome_uf
        string regiao
        string tipo_escopo_geografico "UF | NACIONAL | REGIONAL | EXTERIOR | NAO_INFORMADO"
        int qtd_municipios
        bigint populacao_censo_2022
    }
    DIM_ORGAO {
        string codigo_orgao_maximo PK
        string nome_orgao_maximo
    }
    DIM_MACRO_MENSAL {
        string ano_mes PK
        string sigla_uf PK
        decimal ipca_mensal_pct
        string tipo_referencia_ipca
        decimal dolar_ptax_medio
        decimal focus_ipca_mediana
        decimal desvio_ipca_vs_focus
    }
    FCT_CONVENIOS {
        string id_convenio PK
        string ano_mes FK
        string sigla_uf FK
        string codigo_orgao_maximo FK
        string tipo_instrumento
        string situacao
        string nome_convenente
        decimal valor_global_brl
        decimal valor_liberado_brl
        decimal valor_contrapartida_brl
        decimal valor_global_usd
        decimal taxa_execucao_pct
        decimal erosao_inflacionaria_mensal_brl
        boolean flag_execucao_parada
        int qtd_convenios_convenente_window
    }
    FCT_EMENDAS {
        string codigo_emenda PK
        int ano FK
        string sigla_uf FK
        string funcao
        string autor
        decimal valor_empenhado_brl
        decimal valor_liquidado_brl
        decimal valor_pago_brl
        decimal taxa_pagamento_pct
    }
```

Além do **Star Schema** (`dim_*` + `fct_*`), a Gold publica **3 Data Marts pré-agregados** para consumo direto de BI (sem risco de *fan-out* de população):
1. `gold.mart_equidade_regional_uf` — grão `(ano_mes, sigla_uf)`: recursos *per capita*, execução ponderada, contrapartida, IPCA vs. Focus, Dólar PTAX.
2. `gold.mart_gargalos_execucao_orgao` — grão `(ano_mes, codigo_orgao_maximo, tipo_instrumento, situacao)`: saldo pendente, convênios parados, duração média e erosão inflacionária mensal.
3. `gold.mart_convenios_vs_emendas_funcao` — grão `(ano, sigla_uf, funcao)`: comparação integrada entre volume/execução de Convênios e Emendas Parlamentares por função de governo e UF.

---

## 7. Proposed Changes (Estrutura de Arquivos e Componentes)

A arquitetura mantém separação estrita: **lógica POO testável em `src/`**, **transformações analíticas em `sql/`**, **orquestração parametrizada via widgets em `notebooks/`**, **Workflow as Code em `workflows/`**, **testes unitários em `tests/`** e **documentação/ADRs em `docs/`**.

---

### Componente 1: Git, Shift-Left Security, Governança de Repositório e CI/CD Autônomo

#### [NEW] `.gitignore`, `.env.example`, `requirements.txt`, `requirements-dev.txt`, `pyproject.toml`
- **`.gitignore` defensivo de Engenharia de Dados:** bloqueia `.env`, `*.key`, `*.pem`, `input/` (evitando subir os ~65 MB de livros PDF/EPUB), `data/`, `output/`, `__pycache__/`, `.pytest_cache/`, `.coverage`.
- **Separação de dependências:** `requirements.txt` (runtime enxuto para Databricks Serverless: apenas `requests` pinado) vs. `requirements-dev.txt` (CI/dev: `pytest`, `pytest-cov`, `responses`, `ruff`, `bandit`, `pip-audit`, `pre-commit`).
- **`pyproject.toml`:** configuração centralizada de `ruff` (lint + formatação), `pytest` (com `--cov=src --cov-fail-under=80`) e `bandit`.

#### [NEW] `.pre-commit-config.yaml` & `.github/pull_request_template.md`
- **Shift-Left local (antes do commit sair da máquina):** `ruff` (lint/format), `gitleaks` (bloqueio de credenciais), `check-json` (valida `config/apis/*.json` e `workflows/*.json`), `check-added-large-files` (bloqueia arquivos > 1 MB).
- **Fluxo Git seguro:** `main` protegida (conectada ao Databricks Git Folder), desenvolvimento em `feature/*` / `fix/*` com **Conventional Commits** e PR template com checklist DataOps.

#### [NEW] `.github/workflows/ci.yml` (Quality & Security Gate — todo PR e push em `main`)
- **`permissions: contents: read`** (princípio do menor privilégio).
- **Job 1 (`lint-and-contracts`):** `ruff check` + `ruff format --check` + validação estrutural de `config/apis/*.json`, `workflows/gov_br_lakehouse_job.json` e placeholders dos scripts `sql/**/*.sql`.
- **Job 2 (`security-scan`):** `gitleaks` (secret scanning), `bandit -r src/ -ll` (SAST Python) e `pip-audit -r requirements.txt` (SCA de vulnerabilidades).
- **Job 3 (`unit-tests`):** `pytest tests/ -v --cov=src --cov-fail-under=80` (Python 3.12, roda em < 2s sem exigir Spark/Java).

#### [NEW] `.github/workflows/cd-databricks.yml` (CD Autônomo — push em `main` ou `workflow_dispatch`)
- Ativado via variável de repositório (`ENABLE_DATABRICKS_CD == 'true'`) e credenciais exclusivas em **GitHub Actions Secrets** (`DATABRICKS_HOST`, `DATABRICKS_TOKEN`).
- Atualiza automaticamente o **Databricks Git Folder** (`databricks repos update --branch main`) após o CI passar, mantendo o código do Workflow 100% sincronizado sem ação manual, com opção de disparo manual (`workflow_dispatch`) para validação pós-deploy.

#### [NEW] `docs/DECISIONS.md` & `docs/DATA_SYSTEM_DESIGN.md`
- **`docs/DECISIONS.md`:** Registro de Decisões de Arquitetura (**ADRs 001–015**) cobrindo todo o ciclo de vida, observabilidade, segurança, Git e CI/CD.
- **`docs/DATA_SYSTEM_DESIGN.md`:** Data System Design completo (RF/RNF, estimativa de volumetria/capacidade, diagramas C4/Classes/Sequência, contratos físicos de camada, matriz Defense-in-Depth e FMEA/Runbook de recuperação).

---

### Componente 2: Configuração em Camadas (`config/apis/` + `src/config/`) e Core HTTP (`src/core/`)

#### [NEW] `config/apis/cgu.json`, `config/apis/ibge.json`, `config/apis/bcb.json`
- Arquivos JSON declarativos e separados por domínio contendo endpoints, estratégia de paginação/chunking, parâmetros padrão, `rate_limit_per_min`, `timeout_seconds`, `allow_stale_fallback`, `allow_404_empty` e `expected_root_type`.

#### [NEW] `src/config/settings.py` & `src/config/api_config_loader.py`
- `PipelineSettings` e `APISourceConfig` (dataclasses imutáveis e validadas).
- `ConfigLoader` mescla **Camada 1 (`config/apis/*.json`) + Camada 2 (`dbutils.widgets` / Workflow `job_parameters`) + Camada 3 (`dbutils.secrets.get`)**.
- Valida regras de consistência (`end_date >= start_date`, limites numéricos, nomes de catálogo/schema válidos contra SQL injection e integridade do JSON de APIs).

#### [NEW] `src/core/exceptions.py`
- Hierarquia tipada: `PipelineError` → `ConfigurationError`, `ConnectivityError`, `APIError` (`APIAuthError`, `APIClientError`, `APIRedirectError`, `APIRateLimitError`, `APICircuitOpenError`, `APIInvalidPayloadError`, `APIPaginationLoopError`, `APIUnexpectedStatusError`), `StorageError`, `DataQualityError`.

#### [NEW] `src/core/logger.py`
- Logger estruturado com redação automática de segredos (`chave-api-dados`, tokens) e campos padronizados (`timestamp`, `level`, `run_id`, `layer`, `entity`, `event`, `duration_ms`).

#### [NEW] `src/core/http_policy.py` & `src/core/http_client.py`
- `HTTPStatusPolicy`: tabela explícita + **catch-all determinístico por classe** (`2xx`, `3xx`, `4xx`, `5xx`, códigos CDN `520`–`530`/`598`/`599` e códigos exóticos `<100`/`>=600`), garantindo que nenhum retorno numérico não mapeado passe despercebido.
- `SlidingWindowRateLimiter`: controle de taxa thread-safe por host.
- `CircuitBreaker`: máquina de estados `CLOSED` / `OPEN` / `HALF_OPEN` por host.
- `ResilientHTTPClient`: injeção de dependência de `session`, `policy`, `rate_limiter`, `circuit_breaker` e `sleep_fn` (testes unitários instantâneos). Implementa todos os fallbacks da Seção 5 e 5.1.

---

### Componente 3: Extratores em POO (`src/extractors/`)

#### [NEW] `src/extractors/base.py`
- `BaseExtractor(ABC)` usando **Template Method**:
  1. `preflight_check()` (HTTPS 443)
  2. `extract()` (lógica concreta de paginação/chunking com guarda de hash SHA-256 anti-loop infinito)
  3. `validate_payload()` (contrato mínimo antes de gravar)
  4. `write_to_landing()` (gravação particionada `/Volumes/<catalog>/<schema>/<volume>/<entity>/ano=YYYY/mes=MM/dia=DD/` + `_manifest.json` atômico + suporte a *stale fallback* para dimensões).

#### [NEW] `src/extractors/transparencia_extractor.py`
- `ConveniosExtractor(BaseExtractor)`: fatiamento automático em janelas mensais (`build_monthly_windows`), paginação com hash-guard e controle de `max_pages`.
- `EmendasExtractor(BaseExtractor)`: extração paginada por ano de exercício (`ano`), com guarda anti-loop e truncamento rastreado.

#### [NEW] `src/extractors/ibge_extractor.py`
- `IBGEMunicipiosExtractor(BaseExtractor)`: localidades com `allow_stale_fallback=True`.
- `IBGEPopulacaoExtractor(BaseExtractor)`: SIDRA Tabela 4714 (Censo 2022) com `allow_stale_fallback=True`.
- `IBGEIpcaExtractor(BaseExtractor)`: SIDRA Tabela 7060 (IPCA Regional + Nacional) com chunking automático de 12 períodos (`YYYYMM`).

#### [NEW] `src/extractors/bcb_extractor.py`
- `BCBPTAXExtractor(BaseExtractor)`: SGS Série 1 (Dólar PTAX) com chunking anual seguro e validação de lista.
- `BCBFocusExtractor(BaseExtractor)`: API **Olinda** com **paginação OData** (`$top`, `$skip`, `$filter`, `$orderby`, `$format=json`) e extração do envelope `value[]`.

---

### Componente 4: Camadas Medallion, Upsert, SQL Runner, Data Quality WAP e Governança Delta (`src/` e `sql/`)

#### [NEW] `src/bronze/ingestor.py`
- `BronzeIngestor`: lê apenas a partição da data de extração (`ano=YYYY/mes=MM/dia=DD`) no modo `incremental` (ou histórico completo em `full`) com `columnNameOfCorruptRecord="_corrupt_record"`, isola registros corrompidos em `bronze._quarantine_corrupt_records`, anexa metadados obrigatórios (`_ingested_at_utc`, `_source_api`, `_source_file` via `_metadata.file_path`, `_run_id`, `_extraction_date`) e grava de forma **idempotente** com `replaceWhere("_extraction_date = '<YYYY-MM-DD>'")` + `mergeSchema=true`.

#### [NEW] `src/transformers/sql_runner.py` & `src/transformers/silver_upserter.py`
- `SQLRunner`: carrega arquivos `.sql` parametrizados (`${catalog}`, `${schema_bronze}`, `${schema_silver}`, `${schema_gold}`, `${run_date}`), valida identificadores contra SQL Injection (`^[a-zA-Z_][a-zA-Z0-9_]{0,63}$`) e executa em Spark SQL com log de métricas.
- `SilverUpserter`: executa **`MERGE INTO`** idempotente na Silver usando chave de negócio + `_record_hash` (SHA-256 das colunas de negócio) sobre tabelas com **Liquid Clustering (`CLUSTER BY`)**, registrando métricas reais do Delta (`num_inserted_rows`, `num_updated_rows`) para `ops.pipeline_run_audit`.
- **Proteção PII/LGPD:** na Silver (`01_convenios.sql`), garante mascaramento/anonimização de qualquer documento de 11 dígitos (CPF), preservando apenas CNPJs públicos (14 dígitos).

#### [NEW] `sql/silver/*.sql` (6 scripts)
- `01_convenios.sql`: flatten 4 níveis, detecção da inversão `uf.sigla ↔ uf.nome`, parsing dual de datas (ISO + BR), conversão monetária `DECIMAL(18,2)`, proteção PII/LGPD (CPF vs CNPJ), dedup determinística (`ROW_NUMBER()`), cálculo de `_record_hash`.
- `02_emendas.sql`: normalização de strings monetárias BR (`1.234,56` → `DECIMAL(18,2)`), mapeamento defensivo de `localidadeDoGasto` para `sigla_uf` + membros especiais Kimball (`BR`/`EX`/`RG`/`NI`), dedup por `codigo_emenda`.
- `03_ibge_localidades_pop.sql`: desaninhamento de 4–5 níveis de municípios + `EXPLODE` de população Censo 2022 por UF.
- `04_ibge_ipca_regional.sql`: **triplo `LATERAL VIEW EXPLODE`** + `FROM_JSON(TO_JSON(...), 'MAP<STRING,STRING>')` + tratamento de `'...'`/`'-'`.
- `05_bcb_dolar_mensal.sql`: cast seguro de data BR e valor decimal + agregação mensal (`AVG`, `MIN`, `MAX`, dias úteis).
- `06_bcb_focus_mensal.sql`: normalização do payload OData Focus (expectativas de IPCA e Câmbio por `ano_mes`).

#### [NEW] `sql/gold/*.sql` (9 scripts — Star Schema + 3 Data Marts)
- Dimensões: `01_dim_tempo.sql`, `02_dim_geografia.sql` (com membros especiais Kimball `BR`, `EX`, `RG`, `NI` e `tipo_escopo_geografico`), `03_dim_orgao.sql`, `04_dim_macro_mensal.sql` (com fallback `REGIONAL_UF` → `NACIONAL_FALLBACK` e desvio `IPCA realizado - Focus`).
- Fatos: `05_fct_convenios.sql` (com contrapartida, USD PTAX, erosão inflacionária mensal, flag execução parada e Window Functions de recorrência/Pareto), `06_fct_emendas.sql`.
- Data Marts: `07_mart_equidade_regional_uf.sql`, `08_mart_gargalos_execucao_orgao.sql`, `09_mart_convenios_vs_emendas_funcao.sql`.

#### [NEW] `src/quality/rules.py`, `src/quality/validator.py` & `src/quality/gate_runner.py`
- `DataQualityEngine` (padrão **Write-Audit-Publish / WAP**):
  - Regras desacopladas em POO (`SchemaRule`, `NullRatioRule`, `UniquenessRule`, `RangeRule`, `DomainRule`, `ReferentialIntegrityRule`, `RowCountRule`).
  - `GateRunner`: executa os **Inter-Task Gates** (`post_landing`, `post_bronze`, `post_silver`, `post_gold_smoke`) consumindo e publicando métricas via `dbutils.jobs.taskValues`.
  - Na Gold, exporta relatórios de auditoria (**JSON + CSV**) no Volume UC (`/Volumes/<catalog>/gold/reports/`) **antes** do Fail-Fast, e só promove para a Gold oficial se 100% das regras `CRITICAL` passarem.

#### [NEW] `src/governance/delta_manager.py` & `src/governance/catalog_comments.py`
- **Governança de Metadados:** aplica `COMMENT ON TABLE` e **`ALTER TABLE ... ALTER COLUMN ... COMMENT`** em todas as tabelas e colunas principais da Gold no Unity Catalog.
- **Otimização Delta (Padrão Serverless):** tabelas Silver e Gold criadas com **Liquid Clustering (`CLUSTER BY`)**, manutenção via `OPTIMIZE` + `VACUUM ... RETAIN 168 HOURS` (sem mistura incompatível com `PARTITION BY`/`ZORDER`).
- **Auditoria & Time Travel:** registra `DESCRIBE HISTORY` e executa consulta comparativa com `VERSION AS OF` após `MERGE INTO`.

#### [NEW] `src/observability/telemetry.py`, `src/observability/anomaly.py` & `src/observability/ops_writer.py`
- `ObservabilityContext`: *context manager* `track_step(layer, entity)` que mede `duration_ms`, captura contagens, telemetria HTTP (`APITelemetrySnapshot`) e exceções com *sink* injetável (100% testável em memória sem Spark).
- `VolumeAnomalyDetector`: calcula desvio percentual frente à média móvel de 7 execuções (`volume_delta_pct`) e `data_freshness_hours`, detectando quedas abruptas ou picos anômalos.
- `OpsAuditWriter`: persiste registros nas 4 tabelas Delta `ops.*` com escrita *fail-safe* (nunca mascara a exceção raiz de negócio caso haja falha secundária de log).

---

### Componente 5: Notebooks Parametrizados, Gates entre Tasks, Databricks Workflow (DAG) e AI/BI Dashboard

#### [NEW] `notebooks/` (Notebooks `.py` formato Databricks Source `# Databricks notebook source`)
1. `00_preflight_ops.py`: cria schemas (`landing`, `bronze`, `silver`, `gold`, `ops`) e Volumes no Unity Catalog, valida presença do Secret da CGU e executa pre-flight HTTPS 443 (sem `pytest` em produção — `pytest` fica no CI/dev).
2. `01_ingestao_apis_landing.py`: widgets dinâmicos (`catalog`, `start_date=AUTO`, `end_date=AUTO`, `load_mode`, `entities`, `max_pages_override`, `run_id`), extração das 6 fontes para Landing Volume + `_manifest.json`.
3. `99_gate_validator.py`: **notebook reutilizável de Inter-Task Gates** (acionado no DAG com `gate_stage=post_landing|post_bronze|post_silver` e `max_retries=0`) validando contratos entre camadas antes de liberar a próxima etapa.
4. `02_camada_bronze.py`: ingestão fiel JSON → Delta Managed Tables com `replaceWhere(_extraction_date)` + quarentena `_corrupt_record` + `_metadata.file_path`.
5. `03_camada_silver_upsert.py`: Spark SQL modular + `MERGE INTO` idempotente + `_record_hash` + Liquid Clustering + proteção PII/LGPD.
6. `04_camada_gold_staging.py`: construção do Star Schema (`dim_*`, `fct_*`) e 3 Data Marts em staging.
7. `05_quality_wap_publish_governanca.py`: Gate 4 (`DataQualityEngine` WAP + FK Integrity + relatórios JSON/CSV), promoção Gold, `COMMENT ON TABLE/COLUMN`, `OPTIMIZE`/`VACUUM`, `DESCRIBE HISTORY` e **Time Travel (`VERSION AS OF`)**.
8. `06_smoke_test_bi_e_exploracao.py`: Gate 5 (Smoke Test automatizado das 5 consultas executivas do **AI/BI Dashboard** sobre a Gold publicada).
9. `07_ops_audit_summary.py`: executado com **`run_if: "ALL_DONE"`** no Workflow, consolida `taskValues` de todas as etapas e grava o registro de auditoria (`SUCCESS`/`FAILED`, contagens, duração) em **`ops.pipeline_run_audit`**.

#### [NEW] `workflows/gov_br_lakehouse_job.json`
- Definição versionada (*Workflow as Code*) para **Databricks Serverless** contendo:
  - Bloco **`environments`** (Serverless Environment Spec com `requests` pinado, sem `%pip install` por notebook).
  - Agendamento **`UNPAUSED`**: Diário às **06h00 BRT** (`0 0 6 * * ?`, `America/Sao_Paulo`), `max_concurrent_runs: 1`.
  - DAG completo com **Inter-Task Gates**: `00_preflight` → `01_landing` → `gate_01_landing` → `02_bronze` → `gate_02_bronze` → `03_silver` → `gate_03_silver` → `04_gold_staging` → `05_wap_publish_governanca` → `06_smoke_test_bi` → `07_ops_audit_summary (ALL_DONE)`.
  - `max_retries: 2` na ingestão, `max_retries: 0` nos Gates, `timeout_seconds` por task e `job_parameters` repassados aos widgets.

#### [NEW] `README.md`
- Documentação técnica completa conforme Seção 05 do edital: problema de negócio, APIs escolhidas e complexidade, diagrama da arquitetura Medalhão + Star Schema, matriz de fallbacks HTTP, explicitação dos **5 pilares conceituais de observabilidade consolidados em 4 tabelas Delta no schema `ops`**, justificativa técnica do catálogo padrão **`workspace`** no Databricks Free Edition, instruções passo a passo de configuração (Secrets, Git Folder, Workflow, AI/BI Dashboard) e guia de evidências.

---

### Componente 6: Suíte de Testes Automatizados (`tests/`)

#### [NEW] `tests/` (Unitários 100% Python — rodam localmente e no CI sem precisar de cluster Spark)
- `test_http_client.py`: testa `429` com `Retry-After` (int e HTTP-date), `5xx` e códigos CDN (`520`–`524`) com backoff/jitter, `401/403` fail-fast sem retry, `204/304` empty success, **códigos numéricos não mapeados** (`202`, `307` redirect loop, `418`, `499`, `501`, `540`, `999`), `CircuitBreaker` (open/half-open/closed), `200 OK` com HTML/WAF ou erro embutido no JSON, UTF-8 BOM/charset fallback e corpo vazio/null.
- `test_extractors.py`: testa fatiamento mensal (`build_monthly_windows`), chunking de 12 meses IBGE, paginação numérica CGU, paginação OData (`$top`/`$skip`) BCB Olinda, detecção de loop infinito por hash SHA-256, alerta de truncamento por `max_pages`, escrita atômica de `_manifest.json` e *stale landing fallback*.
- `test_settings_and_sql_runner.py`: testa carregamento e validação de `config/apis/*.json`, precedência de overrides via `dbutils.widgets`, proteção contra identificadores inválidos e renderização correta dos templates `.sql`.
- `test_quality_engine.py`: testa todas as regras do `DataQualityEngine`, geração de relatórios JSON/CSV antes do fail-fast e bloqueio da publicação quando uma regra `CRITICAL` falha.
- `test_observability.py`: testa `ObservabilityContext.track_step()` (sucesso, exceção e medição de duração), agregação de `APITelemetrySnapshot` (latência, retries, 429/5xx, fallback), `VolumeAnomalyDetector` (baseline 7 runs, queda >50%, pico >300%, cold-start sem histórico) e redação de segredos nos logs JSON.

---

## 8. Verification Plan

### Automated Tests (Local + GitHub Actions CI)
```bash
pytest tests/ -v --cov=src --cov-fail-under=80 --tb=short
```
- **Cobertura esperada:** >= 80% em `src/`, cobrindo 100% dos fluxos de fallback HTTP (comuns e incomuns + códigos não mapeados), paginação/chunking/anti-loop dos extratores, validação de configuração JSON/Widgets/SQL, `VolumeAnomalyDetector` e regras do `DataQualityEngine` (WAP).

### Manual Verification (Databricks Free Edition — E2E)
1. **Conectividade & Setup:** Executar `00_preflight_ops.py` no Databricks Free Edition Serverless confirmando criação dos 5 schemas (`landing`, `bronze`, `silver`, `gold`, `ops`) e Volume no catálogo `workspace` (ou catálogo informado no widget), presença do Secret da CGU e alcance HTTPS 443 para CGU, IBGE e BCB.
2. **Execução do Workflow DAG (11 Tarefas):** Importar/configurar `workflows/gov_br_lakehouse_job.json` em **Workflows → Jobs**, executar o DAG completo de 11 tarefas (`00_preflight_ops` → `01_ingestao_landing` → `gate_01_landing` → `02_camada_bronze` → `gate_02_bronze` → `03_camada_silver_upsert` → `gate_03_silver` → `04_camada_gold_staging` → `05_gate4_wap_publish_governanca` → `06_smoke_test_bi` → `07_ops_audit_summary`) e confirmar todas as tarefas em verde.
3. **Validação de Idempotência (2x Run):** Reexecutar o Workflow para a mesma janela de datas e verificar:
   - `replaceWhere` na Bronze e `MERGE INTO` na Silver com **0 duplicatas** nas chaves primárias e `numTargetRowsUpdated = 0` na 2ª execução.
   - Contagens idênticas na Gold entre a 1ª e a 2ª execução.
4. **Validação de Delta Lake & Governança:**
   - Conferir `DESCRIBE HISTORY` e consulta `SELECT COUNT(*) FROM ... VERSION AS OF 0` (Time Travel) no notebook `05_quality_wap_publish_governanca.py`.
   - Conferir execução bem-sucedida de `OPTIMIZE` (Liquid Clustering `CLUSTER BY`) e `VACUUM ... RETAIN 168 HOURS`.
   - Conferir no **Catalog Explorer (Unity Catalog)** as descrições preenchidas nas tabelas e colunas da Gold (`COMMENT ON TABLE` / `ALTER COLUMN COMMENT`).
5. **Histórico Contínuo até 30/12/2026, Performance & Entregáveis:**
   - Manter o agendamento diário às **06h00 BRT (`UNPAUSED`)** ativo até **30/12/2026 - 12h**, acumulando múltiplas execuções reais em `ops.pipeline_run_audit` e versões incrementais no `DESCRIBE HISTORY` das tabelas Delta como evidência direta da Seção 05 do edital.
   - Validar as 5 perguntas de negócio no notebook `06_smoke_test_bi_e_exploracao.py` e construir o **Databricks AI/BI Dashboard** utilizando os 6 prompts estruturados (incluindo aba DataOps sobre as 4 tabelas `ops.*`) documentados em `docs/DECISIONS.md`.
   - Capturar evidências de **Performance & Tuning na UI do Databricks Serverless** (*Query Profile*: Photon, `BroadcastHashJoin`, *Files Pruned / Data Skipping* antes e depois do `OPTIMIZE` + `CLUSTER BY`, *0 Spill to Disk* e *Job Run Timeline*).
   - Salvar evidências (prints do DAG de 11 tarefas + histórico contínuo de execuções verdes + Query Profile + AI/BI Dashboard + JSON do Workflow) em `docs/evidencias/` para entrega até **30/12/2026 - 12h**.
