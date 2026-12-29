# Decisões de Arquitetura (ADRs) & Roadmap

**Projeto:** Gov-BR Finanças Públicas & Macro Lakehouse — Pipeline End-to-End no Databricks Free Edition
**Fundamentação Teórica:** *Fundamentals of Data Engineering* (Reis & Housley), *The Big Book of Data Engineering 2nd Ed.* (Databricks), *DAMA-DMBOK 2nd Ed.*, *Spark: The Definitive Guide* (Chambers & Zaharia) e engenharia de software orientada a objetos (SOLID, *Clean Architecture*, programação defensiva).

---

# Registro de Decisões de Arquitetura (ADRs 001–018)

## ADR-001: Foco 100% Nativo em Databricks Free Edition (Serverless + Unity Catalog + Delta Lake)
- **Contexto:** O projeto anterior (`gov-br-convenios-pipeline`) mantinha uma arquitetura híbrida (Databricks + PySpark local via `run.sh` + Java 17 + Parquet local). O novo desafio (`FT03 – Tiller Petrobras`) exige entrega nativa no **Databricks Free Edition Serverless**, com governança em 3 níveis no **Unity Catalog**, tabelas Delta gerenciadas, otimização Delta, Time Travel e Databricks Workflows.
- **Decisão:** Adotar arquitetura **100% nativa Databricks Serverless + Unity Catalog + Delta Lake**, descartando a camada de emulação local (`LocalStorageAdapter`, `parquet_loader.py`, `spark_factory.py` local e `run.sh`). Utilizar o catálogo dedicado **`gov_br_lakehouse`** (criado com *Default Storage* via SQL `CREATE CATALOG IF NOT EXISTS gov_br_lakehouse`, isolando o projeto de outros schemas já existentes em `workspace`) como padrão em `PipelineSettings` e `workflows/gov_br_lakehouse_job.json`, mantendo também suporte ao widget opcional `schema_prefix` para portabilidade em contas que exijam prefixação dentro de `workspace`. Organizar o projeto em **6 schemas dedicados** (`landing`, `bronze`, `silver`, `gold`, `gold_staging`, `ops`). Manter a suíte de testes unitários (`pytest`) em Python puro com *mocks* para rodar localmente e no CI sem exigir Java 17 nem cluster Spark local.
- **Alternativas Consideradas:** (1) Manter modo híbrido local + Databricks — aumenta complexidade acidental, exige manter dois caminhos de storage (Parquet vs. Delta) e não testa features exclusivas do Delta/Unity Catalog (`MERGE INTO`, `OPTIMIZE`, `VACUUM`, `COMMENT ON COLUMN`, Volumes); (2) Escrever tudo solto em notebooks sem `src/` — inviabiliza testes unitários e viola modularização exigida no Nível Pleno.
- **Fundamentação:** *Fundamentals of Data Engineering* (princípio de escolher tecnologias adequadas ao ciclo de vida sem *over-engineering* de infraestrutura paralela) e *Big Book of Data Engineering* (Lakehouse nativo com Unity Catalog como plano único de governança).
- **Consequências:** Código mais limpo, zero código morto de Parquet local, 100% aderente às restrições do Serverless (sem `/dbfs/`, sem Hive Metastore legado, sem acesso a `spark.sparkContext`/RDDs) e CI ultrarrápido (< 2s).
- **Exceções Não-Nativas Documentadas:** Tudo que o Databricks Free Edition oferece nativamente (Unity Catalog, Volumes, Delta `MERGE INTO`/`CLUSTER BY`/`OPTIMIZE`/`VACUUM`/Time Travel/`_metadata.file_path`, Widgets, Secrets, `taskValues`, Workflows, AI/BI Dashboard e SQL Alerts) é usado nativamente. Componentes customizados restringem-se a: (1) `requests` + `ResilientHTTPClient` (ausência de conector REST genérico para APIs governamentais), (2) `DataQualityEngine` WAP (substitui DLT Expectations no Free Edition e permite testes unitários/export JSON), (3) tabelas `ops.*` (substitui Lakehouse Monitoring/System Tables no Free Edition) e (4) CI/CD no GitHub Actions. Todo o código segue estilo humano com docstrings curtas e objetivas (1–2 linhas).

---

## ADR-002: Evolução das Fontes de Dados (3 Domínios, 6 Endpoints) e Paradigma Batch D-1
- **Contexto:** O desafio pede APIs REST acessíveis via HTTPS (porta 443) com múltiplas entidades relacionadas, estruturas JSON aninhadas/complexas e capacidade de recorte ou paginação. Buscamos evoluir o projeto anterior em complexidade estrutural e analítica.
- **Decisão:** Integrar **6 endpoints distribuídos em 3 domínios distintos** sob processamento **Batch D-1**:
  1. **Finanças Públicas (Autenticada via `chave-api-dados`):** CGU Convênios (`/api-de-dados/convenios`, aninhamento 4 níveis, paginação + fatiamento mensal) **+** CGU Emendas Parlamentares (`/api-de-dados/emendas`, paginação por ano + valores monetários BR).
  2. **Geografia, Demografia & Inflação (Pública):** IBGE Municípios (hierarquia 4–5 níveis), IBGE SIDRA População Censo 2022 (Tabela 4714) e IBGE SIDRA IPCA Regional/Nacional (Tabela 7060 — arrays aninhados exigindo triplo `EXPLODE` + mapa dinâmico).
  3. **Macroeconomia & Expectativas (Pública):** BCB SGS Série 1 (Dólar PTAX diário) **+** BCB Olinda Expectativas de Mercado Focus (envelope OData com paginação `$top`/`$skip` e `$filter`).
- **Alternativas Consideradas:** (1) Usar apenas 1 API simples (ex.: só Open-Meteo) — atenderia o mínimo, mas teria menor riqueza de relacionamentos, autenticação e paginação mista; (2) Processamento Streaming — desnecessário para indicadores fiscais/macroeconômicos de atualização diária/mensal.
- **Fundamentação:** *Fundamentals of Data Engineering* (Cap. Ingestion & Architecture): escolha entre Batch e Streaming deve ser guiada pelo SLA real de negócio (decisões de políticas públicas e auditoria são táticas/estratégicas, não sub-segundo).
- **Consequências:** Demonstra domínio de **dois padrões distintos de paginação** (numérica na CGU + OData `$top`/`$skip` no BCB Olinda), **três estratégias de fatiamento temporal** (mensal, 12 períodos e anual), **autenticação segura** e **aninhamento de até 5 níveis**.

---

## ADR-003: Configuração em 3 Camadas (JSON Config-as-Code + Databricks Widgets + Secrets)
- **Contexto:** Pipelines com múltiplas APIs possuem dezenas de parâmetros estruturais (URLs, estratégia de paginação, `rate_limit_per_min`, timeouts, flags de fallback) e também parâmetros operacionais dinâmicos exigidos no Workflow (janela de datas, catálogo, modo de carga).
- **Decisão:** Implementar **Configuração em 3 Camadas com precedência determinística** via `ConfigLoader`:
  1. **Camada 1 — `config/apis/*.json` (Config-as-Code):** arquivos JSON separados por domínio (`cgu.json`, `ibge.json`, `bcb.json`) versionados no Git e validados em dataclasses imutáveis (`APISourceConfig`).
  2. **Camada 2 — `dbutils.widgets` + Workflow `job_parameters`:** expõe apenas os parâmetros dinâmicos de execução (`catalog`, `start_date`, `end_date`, `load_mode`, `entities`, `max_pages_override`, `run_id`).
  3. **Camada 3 — `dbutils.secrets.get`:** exclusivo para credenciais (`TRANSPARENCIA_API_KEY`), nunca presentes em JSONs nem em widgets texto-plano.
- **Alternativas Consideradas:** (1) Colocar todos os parâmetros das 6 APIs em Widgets — polui a interface do notebook com 30+ campos e acopla configuração de endpoint à UI; (2) Colocar datas/catálogo apenas em JSON — viola a exigência de parametrização dinâmica via Widgets no Databricks Workflow (Seção 3.6 do edital) e exigiria commit no Git para cada backfill.
- **Fundamentação:** *Twelve-Factor App* (Configuração separada do código) + *Fundamentals of Data Engineering* (DataOps & Configuration Management).
- **Consequências:** UI limpa no Databricks, fácil adição de novas APIs sem mexer em notebooks, auditoria de mudanças via Git diff e 100% de segurança de credenciais.

---

## ADR-004: Resiliência HTTP & Política Determinística Catch-All para Códigos Numéricos Não Mapeados
- **Contexto:** No projeto anterior, `ResilientHTTPClient` tratava explicitamente apenas `200` e `{408, 429, 500, 502, 503, 504}`. Em produção, APIs governamentais e CDNs retornam códigos não usuais (`204`, `206`, `304`, `307`, `418`, `451`, `499`, Cloudflare `520`–`530`, `598`/`599`, códigos proprietários `999`) e até HTTP `200 OK` contendo páginas HTML de WAF/manutenção ou JSON com erro embutido.
- **Decisão:** Desacoplar a decisão de status em `src/core/http_policy.py` (`HTTPStatusPolicy`) combinada com `SlidingWindowRateLimiter` (reaproveitado do repo anterior), `CircuitBreaker` por host (`CLOSED → OPEN → HALF_OPEN`) e `PayloadGuard`:
  - **Mapeamento explícito:** `200/201` (sucesso + validação de payload), `204/205/304` (sucesso vazio sem erro de JSON), `401/403` (fail-fast imediato com redação de segredos), `408/425/429` (retry respeitando `Retry-After` int/HTTP-date + backoff + jitter), `400/404/405/406/410/413/414/415/422/451` (fail-fast permanente, com `allow_404_empty` opcional), `500/502/503/504/507/509/520–530/598/599` (retry + CircuitBreaker), `501/505` (fail-fast estrutural).
  - **Catch-All por faixa para códigos não mapeados:** `2xx` (parse defensivo + `WARNING`), `3xx` não resolvido/cross-host (`APIRedirectError` para evitar loops e vazamento de header de auth), `4xx` (`APIUnexpectedStatusError` fail-fast, nunca retry infinito), `5xx` (retry limitado + CircuitBreaker → `APIUnexpectedStatusError`), exóticos `<100` ou `>=600` (`APIUnexpectedStatusError` fail-fast).
  - **PayloadGuard:** strip de UTF-8 BOM (`\ufeff`), fallback de charset (`utf-8-sig` → `latin-1`), detecção de HTML em resposta `200 OK` (tratada como falha transitória elegível a retry) e validação de tipo raiz (`list` vs `dict`).
- **Alternativas Consideradas:** (1) Usar apenas `urllib3.Retry` padrão — não cobre falsos `200 OK` com HTML, não possui Circuit Breaker, não valida tipo raiz nem trata códigos não mapeados com política diferenciada por faixa; (2) Fazer retry para qualquer status != 200 — perigoso (pode causar banimento de API Key em `401/403` ou travar o job em `400/422`).
- **Fundamentação:** *Release It!* (Nygard — padrões de estabilidade: Circuit Breaker, Timeouts, Fail-Fast) e *Fundamentals of Data Engineering* (Resiliência na Ingestão).
- **Consequências:** Comportamento 100% determinístico e auditável para **qualquer** código numérico retornado por uma API externa, protegendo a cota de execução Serverless e a integridade da Landing.

---

## ADR-005: Extratores em POO (Template Method), Guarda Anti-Loop SHA-256, Manifest Atômico e *Stale Fallback*
- **Contexto:** Extratores paginados podem entrar em loop infinito se uma API ignorar o parâmetro `pagina`/`$skip`, ou deixar arquivos parciais corrompidos na Landing caso falhem no meio da paginação. Além disso, APIs de dimensão de baixa volatilidade (ex.: IBGE Municípios/População Censo 2022) não deveriam derrubar a carga diária de fatos caso estejam momentaneamente indisponíveis.
- **Decisão:** Estruturar `BaseExtractor(ABC)` com padrão **Template Method**: `preflight_check()` (HTTPS 443) → `extract()` (com cálculo de **hash SHA-256** por página para interromper loops infinitos) → `validate_payload()` → `write_to_landing()` (gravação de dados + `_manifest.json` atômico contendo contagem, flag `_truncated` e `_is_fallback_data`). Habilitar `allow_stale_fallback=True` apenas para dimensões estáticas configuradas no JSON.
- **Alternativas Consideradas:** (1) Funções procedurais soltas nos notebooks — duplica lógica de paginação, logging e escrita; (2) Falhar o pipeline inteiro se o IBGE Municípios cair por 5 minutos — baixa resiliência operacional para uma dimensão que muda raramente.
- **Fundamentação:** Padrões GoF (*Template Method*, *Dependency Injection*) + *DAMA-DMBOK* (gestão de metadados operacionais e rastreabilidade).
- **Consequências:** Zero risco de loop infinito em paginação, nenhuma leitura de JSON pela metade na Bronze, e degradação graciosa totalmente auditada (`_is_fallback_data=True`).

---

## ADR-006: Landing Particionada em UC Volume + Bronze Fiel com `_metadata.file_path` e Quarentena
- **Contexto:** A Seção 3.1 do edital exige aterrissagem dos JSONs brutos em **Unity Catalog Volume** organizados por entidade e partição temporal (`ano/mês/dia de extração`), e a Seção 3.2 exige ingestão fiel na Bronze com auditoria de quando o dado foi ingerido e qual arquivo o gerou.
- **Decisão:**
  1. Persistir JSONs brutos em `/Volumes/<catalog>/landing/raw_apis/<entidade>/ano=YYYY/mes=MM/dia=DD/`.
  2. Na Bronze, ler com `columnNameOfCorruptRecord="_corrupt_record"`, isolar registros malformados em `bronze._quarantine_corrupt_records` e enriquecer registros válidos com `_ingested_at_utc`, `_source_api`, `_run_id`, `_extraction_date` e `_source_file` via **`_metadata.file_path`**.
- **Alternativas Consideradas:** (1) Usar `F.input_file_name()` — **depreciado e não suportado em Unity Catalog / Databricks Serverless**; (2) Descartar silenciosamente registros corrompidos (`DROPMALFORMED`) — viola rastreabilidade e esconde degradação da origem; (3) Abortar todo o lote por 1 registro malformado sem salvar evidência — dificulta o diagnóstico.
- **Fundamentação:** *Big Book of Data Engineering* (padrão *Dead-Letter / Quarantine Table* na camada Bronze) + documentação oficial Unity Catalog Serverless (`_metadata` hidden struct).
- **Consequências:** Linhagem 100% preservada do arquivo bruto à tabela Delta, compatibilidade nativa com Serverless e visibilidade imediata de problemas de schema na origem.

---

## ADR-007: Camada Silver com Carga Incremental Idempotente (`MERGE INTO`) + `_record_hash`
- **Contexto:** No projeto anterior, a Silver usava `mode("overwrite")`. O novo edital (Seção 3.3 e Nível Pleno) exige explicitamente **carga incremental idempotente (*upsert*)** na Silver para que reexecuções não gerem duplicidades e atualizem apenas registros modificados.
- **Decisão:** Implementar `SilverUpserter` executando Delta Lake **`MERGE INTO`** pela chave de negócio de cada entidade (ex.: `id_convenio`, `codigo_emenda`, `codigo_ibge_municipio`, `(ano_mes, sigla_uf)`), combinado com uma coluna técnica `_record_hash` (`SHA2(CONCAT_WS('|', ...), 256)`):
  - `WHEN MATCHED AND target._record_hash <> source._record_hash THEN UPDATE SET *`
  - `WHEN NOT MATCHED THEN INSERT *`
  - Manter todas as regras defensivas herdadas do projeto anterior (inversão `uf.sigla ↔ uf.nome` da CGU, parsing dual ISO/BR, triplo `EXPLODE` + `MAP` no IBGE, alinhamento temporal via `dataReferencia`).
- **Alternativas Consideradas:** (1) `mode("overwrite")` total — reescreve toda a tabela histórica a cada dia, eleva custo de I/O e perde eficiência incremental; (2) `MERGE INTO` sem `_record_hash` (`WHEN MATCHED THEN UPDATE`) — reescreve arquivos Parquet/Delta mesmo quando nenhuma coluna mudou, gerando *write amplification* e versões Delta desnecessárias.
- **Fundamentação:** *Spark: The Definitive Guide* + *Big Book of Data Engineering* (Delta Lake ACID Upsert e minimização de *write amplification*).
- **Consequências:** Idempotência matemática comprovada (reexecutar 2x seguidas gera 0 updates desnecessários e 0 duplicatas) e histórico Delta limpo para Time Travel.

---

## ADR-008: Modelagem Analítica Gold — Star Schema (`dim_*` + `fct_*`) + 3 Data Marts Pré-Agregados
- **Contexto:** O Nível Pleno exige *modelagem dimensional bem definida na Gold* respondendo a pelo menos 4 perguntas de negócio. Além disso, aprendemos no projeto anterior que expor apenas uma tabela desnormalizada (OBT) para ferramentas de BI leva usuários a cometer erros graves de agregação (somar `populacao_uf` repetida em cada convênio ou calcular média simples de taxas percentuais).
- **Decisão:** Publicar na camada Gold um **Star Schema governado** (`dim_tempo`, `dim_geografia`, `dim_orgao`, `dim_macro_mensal`, `fct_convenios`, `fct_emendas`) **complementado por 3 Data Marts pré-agregados** (`mart_equidade_regional_uf`, `mart_gargalos_execucao_orgao`, `mart_convenios_vs_emendas_funcao`).
- **Alternativas Consideradas:** (1) Apenas uma OBT (`convenios_enriquecidos`) — não atende ao requisito de modelagem dimensional explícita e induz erro de *fan-out* de população no BI; (2) Apenas Star Schema sem Marts — obriga o AI/BI Dashboard a recomputar métricas ponderadas complexas e joins multi-fato em tempo de consulta.
- **Fundamentação:** *Kimball Dimensional Modeling* + *Fundamentals of Data Engineering* (Serving Layer otimizada para o padrão de consumo analítico).
- **Consequências:** O Star Schema garante reutilização, flexibilidade de *drill-down* e governança dimensional; os 3 Data Marts garantem performance instantânea e semântica segura no AI/BI Dashboard.

---

## ADR-009: Fallback Estatístico Transparente para IPCA Regionalizado e Cruzamento com Focus
- **Contexto:** O IBGE (Tabela 7060) publica IPCA para 16 localidades (10 RMs + 6 Capitais) além do índice Brasil, deixando 11 UFs sem medição própria.
- **Decisão:** Manter a regra de `LEFT JOIN` por `(ano_mes, sigla_uf)` com `COALESCE` para o índice nacional (`BR`), gravando obrigatoriamente a coluna de linhagem `tipo_referencia_ipca` (`REGIONAL_UF` vs. `NACIONAL_FALLBACK`), e enriquecer `dim_macro_mensal` com a mediana de expectativa de inflação do **BCB Olinda Focus** para calcular `desvio_ipca_vs_focus`.
- **Alternativas Consideradas:** (1) Deixar 11 UFs com IPCA nulo — quebraria o cálculo de erosão inflacionária para ~25% dos convênios; (2) Aplicar o fallback sem coluna de auditoria — mascararia a origem estatística do dado.
- **Fundamentação:** *DAMA-DMBOK* (dimensões de Completude e Transparência/Linhagem de Dados).
- **Consequências:** 100% de cobertura macroeconômica com rastreabilidade estatística explícita.

---

## ADR-010: Data Quality Gate com Padrão Write-Audit-Publish (WAP) e Integridade Referencial
- **Contexto:** Gravar diretamente na tabela Gold oficial antes de validar qualidade expõe dashboards e usuários de negócio a dados corrompidos ou inconsistentes.
- **Decisão:** Reaproveitar e expandir o padrão **Write-Audit-Publish (WAP)** com `DataQualityEngine` (Padrão *Strategy* via `DataQualityRule(ABC)`):
  1. **Write:** Grava as tabelas Gold primeiro em *staging* (`gold.*_staging`).
  2. **Audit:** Executa regras de `RowCount`, `Schema`, `NullRatio`, `Uniqueness`, `Range`, `AllowedValues` e a nova **`ReferentialIntegrityRule`** (validando que FKs de `fct_convenios`/`fct_emendas` existem nas dimensões `dim_*`). Persiste 100% dos resultados na tabela Delta **`ops.data_quality_history`** no Unity Catalog **antes** do Fail-Fast.
  3. **Publish:** Somente se 100% das regras `ERROR` passarem, promove para as tabelas Gold oficiais.
- **Alternativas Consideradas:** (1) Validar após publicar na Gold — cria janela de exposição de dados corrompidos; (2) Exportar relatórios JSON/CSV avulsos em Volume — redundante com `ops.data_quality_history` e mais difícil de consultar no AI/BI Dashboard e SQL Alerts.
- **Fundamentação:** *DAMA-DMBOK* (6 dimensões de Data Quality) + *Fundamentals of Data Engineering* (DataOps & Circuit Breakers de Qualidade).
- **Consequências:** Garantia arquitetural de que dados inválidos jamais atingem o AI/BI Dashboard, com trilha completa de auditoria 100% em tabela Delta (`ops.data_quality_history`).

---

## ADR-011: Governança de Catálogo e Recursos Avançados Delta Lake (Liquid Clustering `CLUSTER BY`, `OPTIMIZE`, `VACUUM`, Time Travel, Comments)
- **Contexto:** A Seção 3.5 e o Nível Pleno exigem demonstração explícita de **Time Travel**, **Otimização de Armazenamento** (compactação de *small files* + retenção) e **Documentação no Catálogo** (comentários em tabelas **e colunas principais** da Gold). No Delta Lake, `CLUSTER BY` (Liquid Clustering) é mutuamente exclusivo com `PARTITION BY` e `ZORDER BY`.
- **Decisão:** Centralizar em `src/governance/` (`delta_manager.py` e `catalog_comments.py`):
  1. **Catálogo:** Aplicar `COMMENT ON TABLE` e `ALTER TABLE ... ALTER COLUMN ... COMMENT` em todas as tabelas e colunas-chave da Gold no Unity Catalog.
  2. **Otimização Moderna (Serverless):** Adotar **Liquid Clustering (`CLUSTER BY`)** nas tabelas Silver e Gold (sem `PARTITION BY` nem `ZORDER`), executando `OPTIMIZE` incremental + `VACUUM ... RETAIN 168 HOURS` (7 dias — padrão seguro).
  3. **Time Travel & Auditoria:** Executar e documentar `DESCRIBE HISTORY` e consultas `VERSION AS OF` após `MERGE INTO`, comprovando auditoria de versões anteriores.
- **Alternativas Consideradas:** (1) `PARTITION BY` + `ZORDER BY` — sofre com *over-partitioning* e exige reescrita completa ao mudar chaves; (2) `VACUUM RETAIN 0 HOURS` — **anti-pattern** que destrói o Time Travel e pode corromper leitores concorrentes.
- **Fundamentação:** *Big Book of Data Engineering* (Delta Lake Liquid Clustering & Unity Catalog Data Discovery) + *DAMA-DMBOK* (Metadata Management).
- **Consequências:** Tabelas Gold autodocumentadas, *data skipping* adaptativo sem *small files* e conformidade total com auditoria temporal.

---

## ADR-012: Separação Estrita de Responsabilidades (`src/`, `sql/`, `notebooks/`), Inter-Task Gates e Workflow Contínuo (06h00 BRT)
- **Contexto:** O pipeline rodará continuamente em produção no Databricks Free Edition até a apresentação (`30/12/2026`), precisando ser **à prova de erros**, com **validação entre todas as etapas do DAG**, observabilidade histórica e zero duplicação de lógica.
- **Decisão:**
  - `src/` (POO testável) + `sql/` (Spark SQL puro parametrizado) + `notebooks/` (orquestração fina com widgets).
  - **Inter-Task Gates explícitos no DAG:** notebook parametrizado reutilizável (`99_gate_validator.py`) executado entre Landing→Bronze (`gate_01_landing`), Bronze→Silver (`gate_02_bronze`) e Silver→Gold (`gate_03_silver`) com `max_retries: 0` (Fail-Fast), além do Gate 4 (WAP Gold) e Gate 5 (Smoke Test das 5 queries de BI).
  - **Agendamento Contínuo (`UNPAUSED`):** Batch Diário às **06h00 BRT** (`0 0 6 * * ?`, `America/Sao_Paulo`), `max_concurrent_runs: 1`, Serverless `environments` spec e janela deslizante `AUTO` (`D-30..D-1`).
  - **Observabilidade (`ops.pipeline_run_audit`):** task final `07_ops_audit_summary` com **`run_if: "ALL_DONE"`** consolidando `taskValues` (sucesso ou falha) em tabela Delta consultável.
- **Consequências:** Nenhum dado degradado atravessa de uma camada para outra, o DAG exibe claramente os *circuit breakers* na UI do Databricks e a tabela `ops.pipeline_run_audit` comprova o histórico de execuções contínuas para a banca.

---

## ADR-013: Testes Automatizados no CI (`pytest` Puro), Segurança (Secrets + SQL Injection + LGPD) e Membros Especiais Kimball
- **Contexto:** Testes unitários com *mocks* pertencem ao CI/CD (antes do deploy), não ao Job diário de produção. Além disso, parâmetros de widgets precisam ser blindados contra SQL Injection, CPFs eventuais na CGU exigem cuidado LGPD e emendas de escopo `"Nacional"`/`"Exterior"` não podem quebrar a integridade referencial com `dim_geografia`.
- **Decisão:**
  1. **CI/CD:** Manter `pytest` 100% Python + mocks no GitHub Actions (`.github/workflows/ci.yml`), enquanto a Task `00` do Workflow faz apenas **Pre-Flight Operacional** (UC + Secrets + HTTPS 443).
  2. **Segurança & LGPD:** Credenciais **exclusivamente** via `dbutils.secrets.get` (proibido em widgets); validação por regex (`^[a-zA-Z_][a-zA-Z0-9_]{0,63}$`) nos identificadores SQL; mascaramento de CPFs (11 dígitos) na Silver preservando CNPJs públicos (14 dígitos).
  3. **Kimball Special Members:** Incluir linhas conformadas `'BR'`, `'EX'`, `'RG'`, `'NI'` em `dim_geografia` com `tipo_escopo_geografico` para manter 100% de integridade referencial em `fct_emendas`.
- **Consequências:** Separação madura entre CI e produção, segurança de nível corporativo e Star Schema matematicamente íntegro.

---

## ADR-014: Observabilidade Nativa — 5 Pilares Conceituais Consolidados em 4 Tabelas Delta (`ops.*`)
- **Contexto:** Pipelines agendados rodando continuamente sem supervisão manual precisam cobrir os **5 pilares conceituais de Data Observability** (*Freshness, Volume, Schema, Quality e Lineage/SLA*): o pipeline rodou dentro do SLA? Alguma API ficou lenta ou abriu Circuit Breaker? Houve queda brusca de volume? Algum Gate falhou?
- **Decisão:** Implementar o pacote `src/observability/` consolidando esses **5 pilares conceituais em 4 tabelas Delta gerenciadas no schema `ops`** do Unity Catalog — sem depender de SaaS pago externo:
  1. `ops.pipeline_run_audit`: saúde global, SLA (`duration_sec <= 900`) e status final (garantido pela task `07_ops_audit_summary` com `run_if: "ALL_DONE"`).
  2. `ops.layer_step_metrics`: reconciliação `rows_in → rows_out → rows_quarantined`, `operationMetrics` do `MERGE INTO`, `data_freshness_hours` e `volume_delta_pct` contra média móvel de 7 execuções (`VolumeAnomalyDetector`).
  3. `ops.api_call_telemetry`: latência média/máxima, retries, HTTP `429`/`5xx`, códigos não mapeados, eventos de Circuit Breaker, truncamento e *stale fallback*.
  4. `ops.data_quality_history`: série histórica tabular de todas as regras dos Gates 1–5 e WAP Gold.
  - Complementar com logs JSON estruturados (`run_id` + redação de segredos), notificações nativas do Workflow (`on_failure` / `on_duration_warning_threshold_exceeded`) e **Databricks SQL Alerts**.
- **Alternativas Consideradas:** (1) Confiar apenas em logs de stdout do notebook — impossível consultar tendências históricas ou montar gráficos de SLA/anomalia; (2) Integrar Datadog/Monte Carlo/Prometheus — inviável e desnecessário no Databricks Free Edition.
- **Fundamentação:** *Fundamentals of Data Engineering* (DataOps & Observability) + *DAMA-DMBOK* (Operational Metadata & Data Quality Monitoring).
- **Consequências:** Observabilidade end-to-end 100% consultável via SQL e AI/BI Dashboard, com escrita *fail-safe* (falha de telemetria nunca mascara o erro real do pipeline).
- **Hardening de *Job Details* & Trade-offs (E08):** O Workflow `workflows/gov_br_lakehouse_job.json` declara explicitamente `tags` (FinOps/domínio/SLA), `health` (`RUN_DURATION_SECONDS > 900`), `email_notifications` + `notification_settings` (`no_alert_for_skipped_runs: true`, apenas no nível do Job para evitar fadiga de 11 e-mails) e `performance_target: "PERFORMANCE_OPTIMIZED"` (eliminando *drift* com a UI; trade-off: menor latência de *startup* Serverless em troca de maior consumo de DBU em contas pagas). O modo de edição permanece `EDITABLE` (vs. `UI_LOCKED`) para permitir contingência rápida, e o *Lakehouse Monitoring* nativo (`/api/data-quality/v1/monitors`) foi confirmado indisponível no Free Edition (`ListMonitorRequest` RPC não suportado), reforçando o uso do WAP + SQL Alerts v2.

---

## ADR-015: Estratégia Git, Shift-Left Security e CI/CD Autônomo para Databricks
- **Contexto:** O código será desenvolvido em repositório Git conectado ao Databricks via Git Folders. Precisamos impedir que código quebrado, JSONs inválidos, vulnerabilidades ou segredos (como `TRANSPARENCIA_API_KEY` ou arquivos pesados de `input/`) cheguem à branch `main` ou ao Workflow de produção.
- **Decisão:** Adotar fluxo **Feature Branch + Conventional Commits** com `main` protegida e automação em duas camadas:
  1. **Shift-Left Local (`.pre-commit-config.yaml`):** `ruff`, `gitleaks`, `check-json` e `check-added-large-files` (> 1 MB), além de `.gitignore` bloqueando `.env`, `input/`, `data/` e `output/`.
  2. **CI Obrigatório (`.github/workflows/ci.yml`):** permissões mínimas (`contents: read`), separando `requirements.txt` (runtime enxuto) de `requirements-dev.txt`, executando 3 jobs paralelos em todo PR: `lint-and-contracts` (Ruff + validação de `config/apis/*.json`, `workflows/*.json` e `sql/*.sql`), `security-scan` (`gitleaks` + `bandit` SAST + `pip-audit` SCA) e `unit-tests` (`pytest --cov=src --cov-fail-under=80`).
  3. **CD Autônomo (`.github/workflows/cd-databricks.yml`):** após merge na `main` com CI verde, sincroniza automaticamente o **Databricks Git Folder** (`databricks repos update --branch main`) usando `DATABRICKS_HOST` e `DATABRICKS_TOKEN` em GitHub Actions Secrets (habilitado sob `ENABLE_DATABRICKS_CD == 'true'`).
- **Alternativas Consideradas:** (1) Push direto na `main` e pull manual na UI do Databricks — propenso a erro humano e sem gate de segurança; (2) Rodar testes de integração Spark no CI — lento e desnecessário quando toda a lógica de engenharia está desacoplada e testável em Python puro.
- **Fundamentação:** *Fundamentals of Data Engineering* (DataOps: Automation, CI/CD & Security Undercurrents) + *OWASP / DevSecOps Shift-Left*.
- **Consequências:** Entrega autônoma, auditável e segura do commit local até o Databricks Workflow de produção, com cobertura mínima de testes garantida por gate automático.

---

### ADR-016: Lookback Híbrido (`D-7..D-1`), Roteamento Multi-Tabela IBGE & Paralelismo em 2 Níveis (`E09`)
- **Status:** Aceito (`2026-12-14`)
- **Contexto:** Na primeira rodada agendada (`14/12/2026`), a janela `AUTO` uniforme de 30 dias (`D-30..D-1`) fez `convenios` atingir o teto de paginação (`500` páginas = `7.500` registros) em `1.468s` (~24,5 min), violando o SLA de `900s`, enquanto `bcb_focus` baixava 50k linhas sem filtro (`180s`). Além disso, a tabela SIDRA `7060` do IBGE inicia apenas em `2020-01`, impedindo séries históricas desde `2010`/`2019`.
- **Decisão:**
  1. **Lookback Híbrido:** Alterar `AUTO` padrão em `settings.py` para **`D-7..D-1`** (`convenios`, `bcb_ptax`, `emendas`), expandir automaticamente `bcb_focus` para **`$filter=Indicador eq 'IPCA'` de `D-14..D-1`** e `ibge_ipca` para **`M-2..M`** em janelas incrementais curtas.
  2. **Roteamento Multi-Tabela IBGE IPCA:** Mapear períodos `<= 201112` → agregado `2938`, `201201..201912` → agregado `1419`, e `>= 202001` → agregado `7060`.
  3. **Paralelismo em 2 Níveis:** (a) No Job Diário, executar os domínios independentes (`CGU` || `BCB` || `IBGE`) em paralelo via `ThreadPoolExecutor(max_workers=3)` em `01_ingestao_apis_landing.py`; (b) Criar workflow dedicado `workflows/gov_br_lakehouse_backfill_job.json` usando `for_each_task` (`concurrency=3`) apenas na **Landing** (partições isoladas por ano no UC Volume) seguido de **Fan-In único** (`load_mode=full`) para Bronze → Silver → Gold WAP, evitando `ConcurrentAppendException` no Delta Lake.
- **Alternativas Consideradas:** (1) Manter `D-30` e aumentar o SLA para `2700s` — mascararia o truncamento silencioso de `convenios`; (2) Paralelizar Bronze/Silver por ano em múltiplos jobs — causaria conflitos concorrentes de `MERGE INTO` no Delta Lake.
- **Consequências:** Redução drástica da duração diária (recuperando SLA `< 900s`), zero truncamento em `convenios` e cobertura histórica contínua desde `2019-01` (e suporte técnico a `2010+` para Macro).

#### Matriz Decisória de Janelas por Entidade (Fórmula de Lookback)

$$\text{Janela de Lookback} \ge \text{Cadência de Publicação da Fonte} + \text{Latência de Chegada (Late-Arriving)} + \text{Margem de Retificação}$$

| Entidade | Domínio | Frequência Real na Fonte | Latência / Retificação | Janela Diária Adotada | Justificativa Técnica |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`convenios`** | CGU | Diária (dias úteis) | 2–5 dias úteis + retificações de `valorLiberado` | **`D-7..D-1`** | Cobre 5 dias úteis + fim de semana + atrasos do SIAFI sem atingir o teto de 500 páginas da API. |
| **`emendas`** | CGU | Contínua (ano fiscal) | Empenhos, liquidações, pagamentos e *Restos a Pagar* | **Ano corrente (`YYYY`)** | API filtra por `ano`, não por dia; o ano corrente é re-varrido e deduplicado via `MERGE` + `_record_hash`. |
| **`bcb_ptax`** | BCB | Diária (dias úteis) | Sem cotação em finais de semana/feriados | **`D-7..D-1`** | Garante cobertura sobre feriados prolongados e fechamento de mês sem lacunas. |
| **`bcb_focus`** | BCB | **Semanal** (segundas) | Republicações ou feriados às segundas | **`D-14..D-1`** (`$filter`) | Garante sempre 2 boletins completos na janela; filtro OData reduz de 50k para ~1k linhas/dia. |
| **`ibge_ipca`** | IBGE | **Mensal** (~dia 10) | Publica `M-1` no dia ~10 de `M`; raras revisões `M-2` | **`M-2..M`** | No início do mês ainda não há dado de `M`; `M-2..M` captura automaticamente quando `M-1` é divulgado. |
| **`ibge_municipios`** | IBGE | **Baixíssima** (~1x/ano) | Criação/alteração rara de municípios | **TTL 30 dias** (`ADR-017`) | 5.570 municípios praticamente estáticos; *Cadence Guard* evita HTTP redundante. |
| **`ibge_populacao`** | IBGE | **Decenal / Anual** | Censo 2022 (tabela `4714`) estático no curto prazo | **TTL 90 dias** (`ADR-017`) | Imutável entre censos; forçado apenas em `load_mode=full`. |

---

### ADR-017: CDC em 2 Níveis (`Hash-Diff` + `Delta CDF`), Trade-off `SCD1` vs. `SCD2` & Cadência de Reference Data (`E10`)
- **Status:** Aceito (`2026-12-14`)
- **Contexto:** APIs públicas REST (CGU, BCB, IBGE) não oferecem log transacional (WAL/Binlog/Debezium), webhooks ou cursor confiável de `updated_at`. Ao mesmo tempo, re-extrair dimensões quase estáticas (`ibge_municipios`, `ibge_populacao`) todos os dias desperdiça chamadas HTTP e cria arquivos redundantes no UC Volume.
- **Decisão:**
  1. **CDC em 2 Níveis:**
     - **Nível 1 (Borda Externa — State-Based / Hash-Diff CDC):** Janelas deslizantes (`D-7`, `D-14`, `M-2`) capturam *late-arriving facts* e retificações na origem; na Silver, `MERGE INTO` compara `_record_hash` (SHA-256) e atualiza **apenas** registros modificados (`WHEN MATCHED AND target._record_hash <> source._record_hash THEN UPDATE`), evitando *write amplification*.
     - **Nível 2 (Lakehouse Interno — Delta Change Data Feed Nativo):** Todas as tabelas Silver têm `delta.enableChangeDataFeed = true` e retenção de **30 dias**, permitindo auditar `insert`, `update_preimage`, `update_postimage` e `delete` via `table_changes()`.
  2. **SCD Type 1 + Delta CDF vs. SCD Type 2 Explícito:** Adotamos **SCD Type 1** na Silver/Gold para que o analista fiscal consulte sempre o estado oficial vigente sem risco de duplicar valores financeiros em joins temporais, delegando a trilha de auditoria histórica recente (30d) ao **Delta CDF + Time Travel**.
  3. **Limitação Declarada (Hard Deletes):** APIs REST consultadas por janela deslizante não emitem *tombstones* de exclusão física; cancelamentos fiscais são *soft-updates* em `situacao` (capturados pelo `_record_hash`). Eventuais exclusões físicas são reconciliadas apenas em execuções `load_mode=full`.
  4. **Cadence Guard (`refresh_cadence_days`):** Entidades de baixa frequência declaram `refresh_cadence_days` em `config/apis/*.json` (`ibge_municipios: 30`, `ibge_populacao: 90`). Em `load_mode=incremental`, `BaseExtractor` verifica o último `_manifest.json` válido e pula a chamada HTTP (`skipped_by_cadence=True`) se a idade for `< refresh_cadence_days`; `BronzeIngestor` também pula a partição quando ausente e a tabela Bronze já existe. `load_mode=full` ignora o TTL.
- **Alternativas Consideradas:** (1) Implementar SCD Type 2 em todas as tabelas Silver — aumentaria complexidade de joins na Gold sem necessidade de BI; (2) Manter snapshot diário eterno para Censo 2022 — I/O desnecessário no Volume.
- **Consequências:** Zero *write amplification* na Silver, trilha completa de mudanças via `table_changes()`, e eliminação de tráfego HTTP redundante para *Reference Data* mantendo `load_mode=full` como escape hatch.

---

### ADR-018: Tipos Complexos (`STRUCT`, `NAMED_STRUCT`, `VARIANT`) vs. *Flattening* nas Camadas + `QUALIFY` Nativo (`E11`)
- **Status:** Aceito (`2026-12-15`)
- **Contexto:** Na camada Bronze, os JSONs brutos das APIs são ingeridos como `STRUCT`/`ARRAY` aninhados em até 4 níveis (`dimConvenio.*`, `orgao.orgaoMaximo.*`, `microrregiao.mesorregiao.UF.regiao.*`). Surgiu a dúvida arquitetural sobre usar `STRUCT` nativo do Spark também na saída das camadas Silver/Gold e no cálculo do `_record_hash`.
- **Decisão:**
  1. **Bronze → Silver (Leitura Aninhada, Saída Plana + `NAMED_STRUCT` no Hash CDC):**
     - A Silver já consome `STRUCT`/`ARRAY` na leitura (`01_convenios.sql`, `03_ibge_localidades_pop.sql`, `04_ibge_ipca_regional.sql`), mas mantém **colunas de negócio planas** na saída para evitar *breaking changes* de schema, simplificar chaves de `MERGE INTO` e `CLUSTER BY`, e alimentar diretamente a Gold.
     - O cálculo de `_record_hash` em todas as 6 tabelas Silver passa a usar **`SHA2(TO_JSON(NAMED_STRUCT(...)), 256)`**, substituindo `CONCAT_WS('||', ...)`: elimina risco de colisão por delimitador, diferencia `NULL` de string vazia (`''`) e reduz verbosidade de `COALESCE(CAST(...))`.
  2. **Gold (100% Plana para AI/BI & Genie):** O Star Schema e os Data Marts permanecem planos com `COMMENT ON COLUMN` porque **Databricks AI/BI Dashboards** e **Genie** operam melhor sobre colunas escalares.
  3. **`QUALIFY ROW_NUMBER() OVER (...) = 1`:** Adotado nas deduplicações Silver (`01..06`) e Gold (`04_dim_macro_mensal.sql`), eliminando CTEs e colunas `_rn` redundantes.
  4. **Roadmap (`VARIANT`):** O padrão atual `FROM_JSON(TO_JSON(s.serie), 'MAP<STRING,STRING>')` nas séries dinâmicas do IBGE poderá evoluir para o tipo nativo **`VARIANT`** (Databricks DBR 15.3+ / Serverless) na Fase 2 caso surjam novas APIs com alta variabilidade de schema.
- **Alternativas Consideradas:** Aninhar sub-atributos (`convenente`, `orgao`) em `STRUCT`s na saída da Silver — descartado por exigir recriação de `silver.convenios` (`DROP TABLE` + recarga) e refatoração de Gold/Gates sem ganho analítico imediato.
- **Consequências:** Hash CDC mais robusto e sem colisões, SQLs mais concisos e idiomáticos para Databricks Photon, com zero impacto no schema publicado para o BI.

---

### ADR-019: Hardening de Quarentena Semântica, Schema Contract, Anomalia de Volume e Ciclo de Vida Multi-Camada
- **Status:** Aceito (`2026-12-29`)
- **Contexto:** Em produção real, falhas parciais e *schema drift* acontecem antes da camada Gold: (1) o preflight não deve abortar uma API de referência se `allow_stale_fallback=true` e houver snapshot válido; (2) registros com PK nula ou valores financeiros negativos precisam de quarentena semântica antes do `MERGE INTO` na Silver, com limite de segurança (*circuit breaker*); (3) desvios bruscos de volume precisam ser auditados automaticamente; e (4) o armazenamento na Landing e tabelas Bronze/Silver/Ops precisa de manutenção periódica (*TTL* e `OPTIMIZE`/`VACUUM`).
- **Decisão:**
  1. **Preflight Resiliente:** `00_preflight_ops.py` permite prosseguir com `WARNING` quando uma API com `allow_stale_fallback=true` falha no *ping* HTTPS, desde que exista snapshot íntegro na Landing.
  2. **Schema Contract & Anomalia nos Gates:** `GateRunner` aplica `SchemaRule` em `post_bronze` e `post_silver`, e executa `VolumeAnomalyDetector` (média móvel de 7 execuções em `ops.layer_step_metrics`), gravando `volume_anomaly` em `ops.data_quality_history` (`WARNING` em desvios, `ERROR` apenas em 0 linhas).
  3. **Quarentena Semântica na Silver (`_quarantine_invalid_records`):** Antes do `MERGE INTO`, `SilverUpserter` isola linhas com PK nula ou valores monetários negativos em `silver._quarantine_invalid_records` e dispara `DataQualityError` (*circuit breaker*) se a taxa exceder `max_quarantine_ratio = 0.10` (10%).
  4. **Ciclo de Vida Completo (Landing TTL + Multi-Layer Maintenance):** `DeltaManager.prune_landing_partitions(retention_days=90)` remove partições antigas preservando sempre o snapshot válido mais recente de cada entidade, e `optimize_and_vacuum` passa a cobrir **Bronze, Silver, Gold e Ops** com retenção mínima de 30 dias (`720h`).
- **Consequências:** Proteção ponta-a-ponta contra *schema drift*, falhas parciais de dados e acúmulo de *small files*/arquivos brutos, mantendo o pipeline operacional sob indisponibilidade transitória de APIs de referência.

---
---


# Evolução Natural do Projeto (Roadmap Fases 2 e 3)

Trilha evolutiva planejada para operação corporativa em larga escala:

| Fase | Pilar | Evolução Proposta | Benefício Corporativo |
| :--- | :--- | :--- | :--- |
| **Fase 2 (Curto Prazo)** | **Compliance & Risco (Negócio)** | Integrar **CGU CEIS/CNEP** (Cadastro de Empresas Inidôneas e Punidas) + **BrasilAPI CNPJ** (carga batch deduplicada por CNPJ único, evitando N+1). | Cruzar `cnpj_convenente` com sanções ativas e gerar score de risco de compliance na Gold. |
| **Fase 2 (Curto Prazo)** | **CI/CD & IaC** | Migrar a definição do Workflow para **Databricks Asset Bundles (DABs — `databricks.yml`)** com promoção automatizada `dev → staging → prod` via GitHub Actions. | Deploy reproduzível, versionado e sem cliques manuais na UI entre ambientes. |
| **Fase 2 (Curto Prazo)** | **Ingestão Escalável** | Evoluir a leitura Landing → Bronze para **Auto Loader (`cloudFiles`)** com `schemaEvolutionMode = "rescue"` (`_rescued_data`) e **Lakeflow Declarative Pipelines (DLT)** com *Expectations* nativas. | Escalabilidade automática para milhões de arquivos sem listar diretórios manualmente e *schema drift* zero-touch. |
| **Fase 3 (Médio Prazo)** | **Governança & FinOps** | Ativar **Unity Catalog Column Masking / Row-Level Security (RLS)** nativo, **Lakehouse Monitoring** (detecção automática de *data drift*) e dashboards sobre **Databricks System Tables** (`system.billing.usage`, `system.lakeflow.job_run_timeline`). | Controle de acesso fino por perfil (LGPD), alertas proativos de anomalia estatística e governança de custos Serverless (FinOps). |
| **Fase 3 (Médio Prazo)** | **AI & Analytics Avançado** | Publicar **Databricks AI/BI Genie Space** para gestores públicos fazerem perguntas em linguagem natural sobre a Gold + modelo de **Anomaly Detection** para sinalizar convênios com risco precoce de paralisação. | Democratização self-service governada e passagem de analytics descritivo para preditivo/prescritivo. |
