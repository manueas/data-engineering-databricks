# Lições Aprendidas (`LESSONS_LEARNED`)

Registro contínuo de descobertas técnicas, particularidades de APIs reais, comportamento do Databricks Free Edition Serverless, ajustes de rota e resoluções de problemas ao longo da execução do projeto.

> **Como registrar:** adicionar entradas curtas e objetivas sempre que houver mudança de decisão, descoberta de payload ou erro relevante resolvido durante um Épico.

---

## Modelo de Entrada

```markdown
### [YYYY-MM-DD] — Épico E0X: Título curto da lição
- **Contexto / O que aconteceu:** ...
- **Causa raiz:** ...
- **Solução aplicada & Impacto nos docs:** ... (listar docs atualizados, ex.: `DECISIONS.md`, `PLANO_IMPLEMENTACAO.md`)
```

---

## Registros Iniciais (Pré-Implementação — Herdados do Projeto Base)

### [2026-12-11] — Planejamento (Pré-E01): Contratos reais da CGU e IBGE
- **Contexto / O que aconteceu:** Na auditoria de `gov-br-convenios-pipeline`, foram identificados 3 comportamentos não triviais já mapeados para reaproveitamento: (1) inversão de `uf.sigla` ↔ `uf.nome` em `municipioConvenente` na CGU; (2) filtro de datas da CGU operando sobre `dataReferencia` e limitado a janelas de 1 mês; (3) IPCA (SIDRA 7060) cobrindo apenas 16 localidades + Brasil, exigindo fallback transparente para 11 UFs.
- **Causa raiz:** Peculiaridades dos contratos públicos das APIs da CGU e IBGE.
- **Solução aplicada & Impacto nos docs:** Regras defensivas preservadas no desenho de `01_convenios.sql` e `04_dim_macro_mensal.sql`, registradas em `docs/DECISIONS.md` (ADRs 008 e 009).

### [2026-12-11] — Planejamento (Pré-E01): Compatibilidade Delta Lake & Databricks Free Edition Serverless
- **Contexto / O que aconteceu:** Em Serverless/Unity Catalog, `input_file_name()` é depreciado, `CLUSTER BY` (Liquid Clustering) é mutuamente exclusivo com `PARTITION BY` e `ZORDER BY`, e a criação de novos catálogos sem External Location é restrita no Free Edition.
- **Causa raiz:** Restrições e evoluções nativas da arquitetura Serverless + Unity Catalog.
- **Solução aplicada & Impacto nos docs:** Padronizado uso de `_metadata.file_path`, Liquid Clustering (`CLUSTER BY`), catálogo padrão `workspace` com 5 schemas dedicados e `dbutils.secrets.get` exclusivo para credenciais em `docs/PLANO_IMPLEMENTACAO.md`, `docs/DATA_SYSTEM_DESIGN.md` e `docs/DECISIONS.md`.

### [2026-12-12] — Épico E01: Databricks CLI (Homebrew trust / CLT), Gestão Segura de Secrets e SCA (`pip-audit`)
- **Contexto / O que aconteceu:** (1) Ao instalar o Databricks CLI no macOS via `brew tap databricks/tap`, o Homebrew recusou carregar a fórmula de tap de terceiros não confiável e exigiu atualização do Xcode Command Line Tools (`macOS 27`); (2) No primeiro push, o job `Security Scan (Shift-Left)` falhou no `pip-audit` apontando 2 CVEs conhecidas em `requests==2.32.3` (`PYSEC-2026-1872` e `PYSEC-2026-2275`).
- **Causa raiz:** Proteção recente do Homebrew para taps externos, CLT desatualizado para o SO e versão desatualizada de `requests` pinada no `requirements.txt`.
- **Solução aplicada & Impacto nos docs:** Confiada apenas a fórmula oficial (`brew trust --formula databricks/tap/databricks`) + atualização do CLT (com fallback via `setup-cli`), padronizada a gravação interativa de chaves via `databricks secrets put-secret` (sem expor valores no histórico do shell) e atualizado `requirements.txt` para `requests==2.34.2` (CI 100% verde).

### [2026-12-12] — Épico E01: SSL do `pre-commit` no macOS e GitHub Rulesets em Repositório Individual
- **Contexto / O que aconteceu:** (1) `pre-commit` falhou com `SSL: CERTIFICATE_VERIFY_FAILED` no Python 3.12 oficial do macOS (`/Library/Frameworks/Python.framework/...`); (2) No GitHub gratuito, o ruleset `protect-main` não era aplicado enquanto o repositório estava privado, e não aparece na aba clássica `Branches`.
- **Causa raiz:** Instalador oficial do Python no macOS não vincula o bundle `certifi` por padrão, e o GitHub só aplica Rulesets gratuitamente em repositórios públicos (listando-os em `Settings → Rules → Rulesets`).
- **Solução aplicada & Impacto nos docs:** Certificados corrigidos via `sudo "/Applications/Python 3.12/Install Certificates.command"` (alternativa: `SSL_CERT_FILE=/etc/ssl/cert.pem`); repositório tornado público com ruleset `protect-main` ativo (`Required approvals = 0` para permitir PR individual com CI obrigatório).

### [2026-12-12] — Épico E02: Segurança Shift-Left (`Bandit`/`Ruff S311`) e Proteção de Redirecionamento HTTP
- **Contexto / O que aconteceu:** Ao implementar o jitter do backoff exponencial em `src/core/http_client.py` e a política `3xx` em `src/core/http_policy.py`, as regras estritas de segurança (`Bandit` + `Ruff S`) exigiram ausência de `random.uniform` e proteção contra vazamento de headers sensíveis (`chave-api-dados`) em redirects HTTP.
- **Causa raiz:** `random` padrão dispara `S311`/`B311` no pipeline Shift-Left sem supressão (`#nosec`), e `requests.Session.get` segue `3xx` automaticamente por padrão.
- **Solução aplicada & Impacto nos docs:** Jitter implementado com `secrets.randbelow(401)` (`[0.8, 1.2]`) sem `#nosec`, `allow_redirects=False` ativado no `ResilientHTTPClient` para fail-fast via `APIRedirectError`, e cobertura unitária atingiu `93.00%` (44 testes) com `ruff`, `bandit` e `pytest` 100% verdes.

### [2026-12-12] — Épico E03: Validação de Contratos Reais (BCB Olinda OData & CGU OpenAPI)
- **Contexto / O que aconteceu:** Ao validar os endpoints reais na T3.5: (1) o BCB Olinda (`ExpectativaMercadoMensais`) retornou HTTP `400` para `$orderby=Data desc` e `$filter=Indicador eq 'IPCA'` (com erro `Edm.Boolean and Edm.String are not compatible`); (2) o OpenAPI oficial da CGU (`/v3/api-docs`) mostrou que `/api-de-dados/emendas` e `/api-de-dados/convenios` não possuem o parâmetro `quantidadePorPagina`.
- **Causa raiz:** Parser OData proprietário do BCB Olinda rejeita `Data+desc` e espaços codificados como `+` em `$filter`, e os endpoints da CGU usam tamanho de página fixo no servidor (`pagina` apenas).
- **Solução aplicada & Impacto nos docs:** Removidos `$orderby`/`$filter` de `config/apis/bcb.json` (filtro `Indicador = 'IPCA'` movido para a Silver `06_bcb_focus_mensal.sql`) e removido `quantidadePorPagina` de `config/apis/cgu.json`. Campos exatos confirmados (`ConsultaEmendasDTO` e `ExpectativaMercadoMensais`) para a camada Silver no E04.

### [2026-12-12] — Épico E04: Auditoria com Time Travel (30 dias), Change Data Feed (CDF) e Correlação `run_id ↔ delta_version`
- **Contexto / O que aconteceu:** Na revisão arquitetural antes da codificação do E04, identificou-se que a retenção padrão de 7 dias (`168h`) para `VACUUM`, a ausência de `delta.enableChangeDataFeed = true` na Silver/Gold e a falta de registro de `delta_version` em `ops.layer_step_metrics` limitariam auditorias históricas acima de uma semana e o rastreamento linha a linha de alterações.
- **Causa raiz:** Sem `userMetadata` com `run_id` nos commits Delta e sem `delta_version` nas métricas de telemetria, o vínculo entre execução de pipeline e versão do `_delta_log` exige cruzamento manual por timestamp.
- **Solução aplicada & Impacto nos docs:** Adicionado `time_travel_retention_days` (default `30` / `720h`) em `src/config/settings.py`, `delta_version` em `src/observability/telemetry.py`, `userMetadata` + `TBLPROPERTIES` de retenção no `BronzeIngestor` (`src/bronze/ingestor.py`) e `delta.enableChangeDataFeed = 'true'` + `CLUSTER BY` + `DESCRIBE HISTORY` no `SilverUpserter` (`src/transformers/silver_upserter.py`), validados com 57 testes (`93.35%` de cobertura).

### [2026-12-12] E05 — Camada Gold (Star Schema + 3 Marts), Quality WAP & Governança Delta
- **Contexto:** Implementação dos 9 scripts SQL Gold (`sql/gold/01..09_*.sql`), motor de qualidade WAP (`src/quality/`), Gates 1–5 (`GateRunner`), e governança Delta + comentários Unity Catalog (`src/governance/`).
- **Problema / Decisão:** `PipelineSettings` não possuía `schema_gold_staging` para isolar a etapa de Write-Audit-Publish, e `DataQualityError` herda diretamente de `PipelineError` sem aceitar kwargs extras (`rule_name`). Além disso, o `VACUUM` precisava respeitar `settings.retention_hours` (`720h` / 30 dias) em vez de 168h fixo para garantir a janela de Time Travel acordada na E04, e o job `Lint & Contracts` do CI (`.github/workflows/ci.yml`) bloqueou o placeholder `${schema_gold_staging}` nos SQLs Gold por não constar em `allowed_placeholders`.
- **Solução aplicada & Impacto nos docs:** Adicionado `schema_gold_staging` em `PipelineSettings`, `SQLRunner` e na whitelist `allowed_placeholders` de `.github/workflows/ci.yml`, implementados `CREATE OR REPLACE TABLE` com CDF + retenção 30d em `DeltaManager`, e 100% dos testes passando (`67 passed`, `93.96%` cobertura, Ruff e Bandit limpos).

### [2026-12-13] — Consolidação 100% Delta / Unity Catalog (Remoção de Exportação JSON/CSV no DQ)
- **Contexto:** Revisão arquitetural pré-E06 confirmou que todo o consumo e auditoria ocorrem 100% dentro do Databricks (Delta tables, AI/BI Dashboard e SQL Alerts).
- **Decisão & Impacto nos docs:** Removido `_export_reports()` (JSON/CSV em `/Volumes/.../gold/reports/`) de `src/quality/validator.py` e `src/quality/gate_runner.py`. Toda a trilha de auditoria WAP e dos Gates 1–5 fica consolidada na tabela Delta `ops.data_quality_history` (persistida antes do fail-fast). Mantidos apenas os arquivos raw JSON na Landing (`/Volumes/<catalog>/landing/raw/`) como camada de ingestão de APIs REST. Documentos `DECISIONS.md`, `PLANO_IMPLEMENTACAO.md` e `PLANO_EXECUCAO_EPICOS_TASKS.md` sincronizados.

---

## 2026-12-13 — Isolamento Multi-Projeto no Unity Catalog Free Edition (`gov_br_lakehouse`)
- **Contexto:** O catálogo padrão `workspace` já continha schemas de outros projetos (`bronze`, `silver`, `gold`, `landing`, `camara_*`), criando risco de colisão.
- **Armadilha CLI:** `databricks catalogs create gov_br_lakehouse` falha quando *Default Storage* está ativo sem `--storage-root` explícito.
- **Solução & Portabilidade:** Executar `CREATE CATALOG IF NOT EXISTS gov_br_lakehouse` via SQL (SQL Warehouse / Notebook / Statement Execution API) utiliza automaticamente o *Default Storage* do Free Edition e cria o catálogo gerenciado com sucesso. Além disso, `PipelineSettings` recebeu suporte a `schema_prefix` (widget/override) como fallback portável caso o projeto seja executado dentro de um catálogo compartilhado.
- **Impacto nos docs:** `ADR-001` em `docs/DECISIONS.md` e `T6.1`/`T6.2`/`T6.3` em `docs/PLANO_EXECUCAO_EPICOS_TASKS.md` atualizados.

---

## 2026-12-13 — Modernização Databricks Serverless (Environment v4, Spark Connect & `:param` SQL)
- **SQL Parameter Markers (`:param` + `IDENTIFIER(...)`):** O Databricks SQL Editor deprecia `${param}` em favor de `:param`. Como `:param` vincula valores literais (não identificadores de tabela/schema), todos os 15 templates SQL e o `SQLRunner` foram migrados para `IDENTIFIER(:catalog || '.' || :schema_* || '.<table>')`, e o CI passou a bloquear `${...}` legado.
- **Restrições Serverless / Spark Connect:**
  1. `SET spark.databricks.delta.commitInfo.userMetadata` é bloqueado no Serverless (`DeltaManager` agora trata defensivamente sem quebrar o CTAS, mantendo correlação por `run_id` + `delta_version` em `ops.layer_step_metrics`).
  2. `pyspark.dbutils.DBUtils(spark)` falha em Spark Connect; `notebooks/_common.py` prioriza `from databricks.sdk.runtime import dbutils`.
  3. `workflows/gov_br_lakehouse_job.json` atualizado para `environments[].spec.client = "4"` (Python 3.12.3 + Databricks Connect 17.3.2) e nomes de gate exatos (`post_landing`, `post_bronze`, `post_silver`).
  4. `GateRunner` corrigido de `settings.landing_volume_path` (inexistente) para `settings.landing_base_path()`.

---

## 2026-12-13 — Validação E2E Real no Databricks Serverless (WAP Gate em Ação)
- **Caso real do IBGE (`5101837 — Boa Esperança do Norte`):** Na primeira execução E2E até a Gold, o **Gate 4 (`gold_wap`)** bloqueou a promoção para `gold` ao detectar `null_ratio_sigla_uf` em `dim_geografia`. O motivo real na API do IBGE é que o município recém-emancipado (5.571º município) vem com `microrregiao = NULL`, trazendo a UF apenas na hierarquia moderna `` `regiao-imediata`.`regiao-intermediaria`.UF ``.
- **Solução:** `sql/silver/03_ibge_localidades_pop.sql` passou a usar `COALESCE(microrregiao.mesorregiao.UF.*, `regiao-imediata`.`regiao-intermediaria`.UF.*)` e `sql/silver/01_convenios.sql` foi alinhado aos campos reais do payload CGU (`dimConvenio.numero/objeto`, `tipoInstrumento.descricao`, `convenente.cnpjFormatado/cpfFormatado`, `orgao.codigoSIAFI`, `municipioConvenente.*`).
- **`OpsWriter` & Spark Connect `CANNOT_DETERMINE_TYPE`:** Em `spark.createDataFrame(rows)`, colunas que são `None` em todas as linhas do lote fazem o Spark Connect falhar com `CANNOT_DETERMINE_TYPE`. Filtrar chaves totalmente nulas no lote combinando com `.option("mergeSchema", "true")` resolve a escrita em `ops.layer_step_metrics` e `ops.api_call_telemetry`.

---

## 2026-12-13 — Auditoria dos 6 Prompts AI/BI Dashboard (E07)
- **Mart Multi-Fato sem Fan-Out (`09_mart_convenios_vs_emendas_funcao.sql`):** `LEFT JOIN` em `(sigla_uf, ano)` descartava convênios sem emenda correspondente e criava risco de *fan-out* (duplicação) quando uma UF/ano tinha emendas em múltiplas funções. Solução: mapear `dim_orgao.nome_orgao_maximo` → `tema_funcao` nos convênios e unir com `FULL OUTER JOIN` no grão exato `(sigla_uf, ano, tema_funcao)`, enriquecendo com `nome_regiao` e `tipo_escopo_geografico`.
- **IPCA Regional (`04_ibge_ipca_regional.sql` & `config/apis/ibge.json`):** A SIDRA 7060 retorna códigos de 7 dígitos para Capitais (`N6`) e 4 dígitos para Regiões Metropolitanas (`N7`). Comparar código exato de 2 dígitos jogava tudo em `'RG'` (0 linhas `REGIONAL_UF`). Solução: usar `SUBSTR(codigo_localidade_ibge, 1, 2)` e incluir `N7[all]` na extração, ativando `REGIONAL_UF` nas 16 UFs oficiais do IPCA Regional.
- **Observabilidade `ops.*` completa:**
  1. `OpsWriter._normalize_rows` agora também remove chaves com coleções vazias (`[]`/`{}`) em todas as linhas do lote (ex.: `unmapped_status_codes: []`), desbloqueando a criação e escrita em `ops.api_call_telemetry`.
  2. `07_ops_audit_summary.py` passou a calcular `duration_seconds` real (soma de `duration_ms / 1000.0` em `ops.layer_step_metrics`) e `sla_compliant`, evitando confusão com `start_date`/`end_date` da janela de dados.
- **Transparência Metodológica Macro:** O BCB Focus traz projeções futuras (24 meses à frente), onde IPCA/PTAX realizados são naturalmente `'INDISPONIVEL'`; já a cobertura histórica de IPCA/PTAX depende do `load_mode` (`incremental` = 30 dias vs. `backfill`).
- **Janela máxima CGU Convênios (`max_days = 30`):** A API `/api-de-dados/convenios` aceita no máximo 30 dias inclusivos (`dataFinal - dataInicial <= 29 dias`); janelas de 31 dias (`01/01` a `31/01`) retornam `4xx` em execuções *backfill* (`TransparenciaConveniosExtractor` ajustado para `max_days=30`).

---

## 2026-12-13 — Hardening de *Job Details* & Diagnóstico de Data Quality Monitoring no Free Edition
- **Data Quality Monitoring (`/api/data-quality/v1/monitors`) indisponível no Free Edition:** Ao consultar `databricks data-quality list-monitor` no workspace, a plataforma retornou `Error: Could not handle RPC class com.databricks.api.proto.dataquality.v1.ListMonitorRequest`. Isso comprova empiricamente que o *Lakehouse Monitoring* nativo não está habilitado na edição gratuita, validando ainda mais a escolha arquitetural pelo motor **WAP (`DataQualityEngine`) + `ops.data_quality_history` + Databricks SQL Alerts v2**.
- **Eliminação de *Drift* e Governança em *Job Details* (`workflows/gov_br_lakehouse_job.json`):** Foram declarados em código (IaC) e sincronizados via `databricks jobs update` no Job `734755487599845`: `tags` FinOps/governança (6 chaves), `health.rules` (`RUN_DURATION_SECONDS > 900`, alinhado ao SLA de 15 min da ADR-014), `email_notifications` (`on_failure` e `on_duration_warning_threshold_exceeded` com `no_alert_for_skipped_runs: true`) e `performance_target: "PERFORMANCE_OPTIMIZED"`. Mantido `EDITABLE` em vez de `UI_LOCKED` para preservar agilidade de contingência operacional.

---

## 2026-12-14 — Primeira Rodada Agendada, Gargalo `D-30` & Cobertura Histórica (E09)
- **Primeira rodada `PERIODIC` (`run_id = 218197303502105`):** Concluiu com `SUCCESS` (`60/60` regras DQ aprovadas), absorvendo um `HTTP 503` transitório na tentativa 0 de `01_ingestao_apis_landing` via retry automático, mas marcou `sla_compliant = false` (`1.996,59s > 900s`).
- **Causa raiz do gargalo:** Na janela `D-30..D-1`, `convenios` atingiu o teto `max_pages=500` (`7.500` registros em `1.468,4s` / ~24,5 min) e `bcb_focus` baixava `50.000` linhas sem `$filter` (`180,5s`).
- **Descoberta SIDRA IBGE (séries históricas):** A tabela `7060` (POF 2017–2018) só possui períodos a partir de `2020-01`. Para séries desde `2010`/`2019`, é obrigatório rotear `200607..201112` → `2938` e `201201..201912` → `1419`.
- **Solução aplicada (E09):** Lookback `AUTO` reduzido para `D-7..D-1` (com expansão `M-2..M` no IPCA e `$filter` `D-14` no Focus), paralelismo por domínio (`ThreadPoolExecutor`) na Landing diária e novo Workflow dedicado `gov-br-lakehouse-historical-backfill` (`for_each_task` `concurrency=3` na Landing + Fan-In único `load_mode=full` no Delta Lake).
- **Descobertas no Backfill `2019–2025` em Produção:**
  1. **WAF/Rate-Limit Diurno da CGU (`HTTP 403`):** Rodar `concurrency=3` na Landing de `emendas` durante o dia (`06h–00h BRT`) soma > 90 req/min na mesma `TRANSPARENCIA_API_KEY`, levando o WAF da CGU a responder `HTTP 403` (`APIAuthError`) em parte das iterações (`2022–2024`), enquanto BCB/IBGE rodaram 100% em paralelo (~1–3s). Para CGU diurno, executar 1 ano por vez (ou `concurrency=3` apenas na janela da madrugada `00h–05h BRT` / `400 rpm`).
  2. **ANSI Overflow em `fct_emendas` (`NUMERIC_VALUE_OUT_OF_RANGE`):** Dados históricos de `emendas` (`2019–2022`) contêm razões extremas em *Restos a Pagar* (`valor_resto_cancelado_brl / valor_resto_inscrito_brl * 100` > `10^8`), estourando `CAST(... AS DECIMAL(10, 2))` no Spark ANSI mode. Solução em `sql/gold/06_fct_emendas.sql`: usar `TRY_CAST(... AS DECIMAL(18, 2))`.

---

## 2026-12-29 — Auditoria Pré-Entrega, Suspensão por Inatividade no Free Edition & Reautenticação OAuth CLI (E08)
- **Agendamento `PERIODIC` no Databricks Free Edition após inatividade:** Embora o Job `734755487599845` tenha mantido `pause_status = "UNPAUSED"` (`0 0 6 * * ? America/Sao_Paulo`) e executado com **100% `SUCCESS`** por **6 dias consecutivos** (`14/12` → `19/12`), o workspace gratuito interrompeu silenciosamente os disparos agendados entre `20/12` e `29/12` durante o período sem sessão ativa.
- **Expiração do *refresh token* OAuth no Databricks CLI:** Após ~13 dias sem uso, `databricks` CLI retornou `refresh token is invalid` (`Valid: NO` em `databricks auth profiles`). Solução: reautenticar explicitando `--host` e `--profile` (`databricks auth login --host https://dbc-ebe067d1-2899.cloud.databricks.com --profile emanuelsous@gmail.com`).
- **Validação em Produção pré-entrega (`run_id = 1113933740727459`):** Disparo imediato em `29/12/2026` concluído com **11/11 tasks `SUCCESS`**, janela `2026-12-22` → `2026-12-28`, `duration_seconds = 351.3s` (`sla_compliant = true`, `failed_steps = 0`, `failed_critical_dq = 0`) e `gov_br_lakehouse.gold.fct_convenios` evoluído para **`v142`** no Delta History (`OPTIMIZE`, `LIQUID TAGGING`, `VACUUM`).
