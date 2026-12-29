# Gov-BR Finanças Públicas & Macro Lakehouse

Pipeline de Engenharia de Dados *end-to-end*, resiliente, idempotente e governado no **Databricks Free Edition** (Serverless, Unity Catalog, Delta Lake e Workflows), integrando transferências fiscais federais com indicadores geodemográficos e macroeconômicos do Brasil.

> **Repositório GitHub (Público):** https://github.com/manueas/data-engineering-databricks
> **Status do Projeto:** Pipeline completo em produção no Databricks Free Edition (Épicos **E01–E07 e E09–E11 concluídos**; workflow diário `gov-br-lakehouse-daily-pipeline` ativo e `UNPAUSED` às `06h00 BRT`; última execução validada em `29/12/2026` com `11/11` tasks verdes; entrega oficial prevista para `30/12/2026 - 12h`).

---

## 1. Problema de Negócio

> *"Como os recursos federais alocados via Convênios e Emendas Parlamentares estão sendo distribuídos e efetivamente executados nas UFs e regiões do Brasil em relação à população, à inflação regional realizada (IPCA), às expectativas macroeconômicas de mercado (Focus) e ao câmbio (Dólar PTAX), e onde se concentram os maiores gargalos de execução e erosão inflacionária?"*

A camada **Gold** responde diretamente a **5 perguntas táticas de negócio**:
1. **Equidade Regional (*Per Capita*):** quais UFs e regiões recebem mais e menos recursos federais por habitante (`mart_equidade_regional_uf`)?
2. **Eficiência e Gargalos de Execução:** qual a taxa de liberação ponderada por órgão e instrumento, e onde estão os convênios parados com `0%` liberado (`mart_gargalos_execucao_orgao`)?
3. **Impacto Macroeconômico e Erosão Inflacionária:** qual o valor convertido em Dólar (PTAX), o cenário inflacionário regional (IPCA realizado vs. expectativa Focus) e a perda estimada nos saldos pendentes (`fct_convenios` + `dim_macro_mensal`)?
4. **Convênios vs. Emendas Parlamentares:** como se compara o volume alocado/empenhado e a taxa de execução entre Convênios e Emendas por função de governo e UF (`mart_convenios_vs_emendas_funcao`)?
5. **Concentração e Recorrência:** quais convenentes e órgãos concentram maior recorrência e fatia acumulada dos recursos via Window Functions (`fct_convenios`)?

---

## 2. Fontes de Dados (3 Domínios, 6 Endpoints HTTPS 443)

| Domínio | Fonte / Endpoint | Autenticação | Paginação & Fatiamento | Papel no Star Schema |
| :--- | :--- | :---: | :--- | :--- |
| **Finanças Públicas** | CGU — Convênios (`/api-de-dados/convenios`) | `chave-api-dados` (Secrets) | Numérica + janelas de até 30 dias | Fato Principal (`fct_convenios`) |
| **Finanças Públicas** | CGU — Emendas (`/api-de-dados/emendas`) | `chave-api-dados` (Secrets) | Numérica + recorte anual | Fato Complementar (`fct_emendas`) |
| **Geografia** | IBGE — Localidades / Municípios | Pública | Lista completa + *stale fallback* | Dimensão Geográfica (`dim_geografia`) |
| **Demografia** | IBGE SIDRA — População Censo 2022 (Tab. 4714) | Pública | Matriz SIDRA + *stale fallback* | Enriquecimento `dim_geografia` |
| **Inflação Regional** | IBGE SIDRA — IPCA Regional/Nacional (Tab. 7060) | Pública | Chunks de 12 períodos (`N1` + `N6` + `N7`) | Dimensão Macro (`dim_macro_mensal`) |
| **Macroeconomia** | BCB — SGS Série 1 (PTAX) & Olinda Focus | Pública | SGS por período + OData `$top`/`$skip` | Dimensão Macro (`dim_macro_mensal`) |

---

## 3. Arquitetura Medalhão, Unity Catalog & Star Schema

### 3.1 Isolamento no Unity Catalog (`gov_br_lakehouse`)
O projeto adota **governança em 3 níveis** (`gov_br_lakehouse.<schema>.<table>`). Em vez de misturar tabelas no catálogo compartilhado `workspace`, foi criado o catálogo dedicado **`gov_br_lakehouse`** com *Default Storage* gerenciado no Databricks Free Edition, mantendo suporte opcional ao widget `schema_prefix` para portabilidade em contas que exijam prefixação dentro de `workspace`.

Os objetos são organizados em **6 schemas dedicados**:
- `landing` — Unity Catalog Volume `/Volumes/gov_br_lakehouse/landing/raw_apis/<entidade>/ano=YYYY/mes=MM/dia=DD/` com JSONs brutos e `_manifest.json` atômico.
- `bronze` — Tabelas Delta fiéis à origem com linhagem via `_metadata.file_path`, gravação idempotente (`replaceWhere`) e isolamento de falhas em `bronze._quarantine_corrupt_records`.
- `silver` — Tabelas Delta normalizadas via `MERGE INTO` incremental + `_record_hash` determinístico (`SHA2(TO_JSON(NAMED_STRUCT(...)), 256)`), Delta Change Data Feed (CDF), deduplicação `QUALIFY`, `CLUSTER BY` (Liquid Clustering), mascaramento de CPF (LGPD) e tratamento de inversões/formatos mistos da origem.
- `gold_staging` — Área transitória de auditoria do padrão **Write-Audit-Publish (WAP)**.
- `gold` — **Star Schema** governado + **3 Data Marts**, com `COMMENT ON TABLE`/`COLUMN`, `OPTIMIZE` e `VACUUM RETAIN 720 HOURS`.
- `ops` — **4 tabelas Delta** de observabilidade e auditoria operacional.

### 3.2 Fluxo Medalhão & Orquestração

```mermaid
flowchart LR
    API["6 APIs HTTPS 443<br/>(CGU, IBGE, BCB)"] --> L["landing (UC Volume)<br/>ano/mes/dia + _manifest.json"]
    L -->|Gate 1| B["bronze (Delta)<br/>_metadata.file_path + Quarentena"]
    B -->|Gate 2| S["silver (Delta)<br/>MERGE INTO + _record_hash + LGPD"]
    S -->|Gate 3| GS["gold_staging (WAP Write)"]
    GS -->|Gate 4: DQ + FK| G["gold (Star Schema + 3 Marts)<br/>CLUSTER BY + OPTIMIZE + VACUUM"]
    G -->|Gate 5: Smoke Test| BI["AI/BI Dashboard (6 Páginas)<br/>& SQL Alerts v2"]
    L & B & S & GS & G -.-> O["ops (4 Tabelas Delta)<br/>5 Pilares de Observabilidade"]
```

### 3.3 Modelagem Dimensional Gold (Star Schema + 3 Data Marts)

```mermaid
erDiagram
    dim_tempo ||--o{ fct_convenios : "sk_tempo_inicio / sk_tempo_fim"
    dim_geografia ||--o{ fct_convenios : "sk_geografia"
    dim_orgao ||--o{ fct_convenios : "sk_orgao"
    dim_macro_mensal ||--o{ fct_convenios : "sk_macro_mensal"

    dim_tempo ||--o{ fct_emendas : "ano_emenda"
    dim_geografia ||--o{ fct_emendas : "sk_geografia (UF + BR/EX/RG/NI)"

    fct_convenios }o..|| mart_equidade_regional_uf : "agrega UF + populacao"
    fct_emendas }o..|| mart_equidade_regional_uf : "agrega emendas UF"
    fct_convenios }o..|| mart_gargalos_execucao_orgao : "taxa ponderada + parados"
    fct_convenios }o..|| mart_convenios_vs_emendas_funcao : "FULL OUTER JOIN funcao/UF"
    fct_emendas }o..|| mart_convenios_vs_emendas_funcao : "FULL OUTER JOIN funcao/UF"
```

> **Destaques de Modelagem:**
> - **Membros Especiais Kimball (`dim_geografia`):** chaves conformadas `'BR'` (Nacional), `'EX'` (Exterior), `'RG'` (Regional) e `'NI'` (Não Informado) garantem 100% de integridade referencial para emendas sem UF única.
> - **Transparência Estatística (`dim_macro_mensal`):** o IPCA regionalizado do IBGE cobre 16 UFs (`REGIONAL_UF`), aplica fallback para o índice Brasil nas demais 11 UFs/escopos (`NACIONAL_FALLBACK`) e marca projeções futuras do Focus como `INDISPONIVEL`, registrando tudo na coluna `origem_ipca`.
> - **Prevenção de *Fan-Out*:** taxas de execução são sempre calculadas de forma ponderada (`SUM(liberado) / SUM(global)`) e indicadores *per capita* consomem o mart pré-agregado (`mart_equidade_regional_uf`), evitando somar a população repetida em cada convênio.

---

## 4. Observabilidade Nativa: 5 Pilares em 4 Tabelas `ops.*`

Em vez de depender de ferramentas SaaS externas, o pacote `src/observability/` consolida os **5 pilares conceituais de Data Observability** em **4 tabelas Delta** dentro de `gov_br_lakehouse.ops`:

| Tabela Delta (`gov_br_lakehouse.ops.*`) | Pilares Cobertos | O que Registra |
| :--- | :--- | :--- |
| **`ops.pipeline_run_audit`** | **Lineage / SLA & Saúde Global** | `run_id`, `load_mode`, janela, `duration_seconds`, `sla_compliant`, status final (`07_ops_audit_summary` com `run_if="ALL_DONE"`). |
| **`ops.layer_step_metrics`** | **Volume & Freshness** | Reconciliação `rows_in → rows_out → rows_quarantined`, `operationMetrics` do `MERGE INTO`, `data_freshness_hours` e detecção de anomalia contra média móvel de 7 runs. |
| **`ops.api_call_telemetry`** | **Lineage / Saúde de Ingestão** | Latência média/máxima por endpoint, retries, HTTP `429`/`5xx`, códigos inesperados, eventos de Circuit Breaker, truncamento e *stale fallback*. |
| **`ops.data_quality_history`** | **Quality & Schema** | Histórico completo das validações de contrato, nulos, unicidade, intervalos, integridade referencial (`ReferentialIntegrityRule`) e Gate WAP antes do *fail-fast*. |

---

## 5. Nativo Databricks vs. Customizado

O projeto segue o princípio **Databricks-Native First**: utiliza nativamente tudo o que o Databricks Free Edition disponibiliza e isola em Python/GitHub apenas o que a edição gratuita não oferece nativamente:

| Capacidade | Implementação Adotada | Classificação | Justificativa Técnica |
| :--- | :--- | :---: | :--- |
| **Catálogo, Storage & Linhagem** | Unity Catalog (`gov_br_lakehouse`), UC Volume e `_metadata.file_path` | **Nativo** | Governança em 3 níveis e linhagem compatível com Serverless (`input_file_name()` é depreciado). |
| **Armazenamento & Upsert** | Delta Lake `replaceWhere`, `MERGE INTO`, `CLUSTER BY`, `OPTIMIZE`, `VACUUM`, Time Travel | **Nativo** | Idempotência ACID, compactação adaptativa sem `PARTITION BY` + `ZORDER` e auditoria `VERSION AS OF`. |
| **Orquestração & Parametrização** | Databricks Workflows Serverless (`environments`, 11 tasks, `taskValues`), Widgets & Secrets | **Nativo** | Execução agendada `06h00 BRT`, *Inter-Task Gates* fail-fast e isolamento de credenciais. |
| **BI & Alertas** | Databricks AI/BI Dashboard (6 páginas) + Databricks SQL Alerts v2 | **Nativo** | Visualização executiva/DataOps e disparo automático de alertas sobre `ops.*`. |
| **Ingestão HTTP Resiliente** | `src/core/http_client.py` + `http_policy.py` (`RateLimiter`, `CircuitBreaker`, `PayloadGuard`) | **Customizado** | Não há conector nativo para APIs REST governamentais com paginação mista, auth customizada e catch-all HTTP. |
| **Data Quality WAP** | `src/quality/` (`DataQualityEngine` + `ReferentialIntegrityRule`) | **Customizado** | Substitui DLT Expectations no Free Edition, bloqueia publicação na Gold em erro `ERROR` e permite testes unitários. |
| **Tabelas de Observabilidade** | `src/observability/` → `gov_br_lakehouse.ops.*` | **Customizado** | Substitui System Tables / Lakehouse Monitoring pagos mantendo auditoria SQL nativa. |
| **CI/CD & Shift-Left Security** | `.pre-commit-config.yaml` + `.github/workflows/ci.yml` e `cd-databricks.yml` | **Customizado** | `ruff`, `gitleaks`, `bandit`, `pip-audit`, `pytest` (>= 80% cobertura) e sync automático do Git Folder. |

---

## 6. Estrutura do Repositório

```text
data-engineering-databricks/
├── .github/
│   ├── pull_request_template.md
│   └── workflows/
│       ├── ci.yml                      # Ruff, contratos JSON/SQL, Gitleaks, Bandit, pip-audit, pytest
│       └── cd-databricks.yml           # Sync automático do Databricks Git Folder na main
├── config/apis/                        # Config-as-Code por domínio (cgu.json, ibge.json, bcb.json)
├── docs/
│   ├── evidencias/                     # 13+ prints auditados (DAG, Query Profile, Time Travel, AI/BI, Alerts)
│   ├── CHECKLIST_EDITAL_SENIORIDADE.md # Auditoria 1:1 contra o Edital, análise de senioridade e entregáveis
│   ├── DATA_SYSTEM_DESIGN.md           # Requisitos, volumetria, contratos, cadência/CDC e runbook
│   ├── DECISIONS.md                    # 18 ADRs + Guia de Arguição Técnica (16 perguntas)
│   ├── LESSONS_LEARNED.md              # Descobertas reais de APIs, Serverless e Databricks CLI
│   ├── PLANO_EXECUCAO_EPICOS_TASKS.md  # Backlog incremental (E01–E11)
│   └── PLANO_IMPLEMENTACAO.md          # Arquitetura detalhada e modelagem
├── notebooks/                          # Notebooks finos Serverless (00..07, 99_gate_validator, _common)
├── sql/
│   ├── silver/                         # 6 scripts SQL parametrizados (MERGE INTO + LGPD)
│   └── gold/                           # 4 dimensões, 2 fatos e 3 data marts
├── src/
│   ├── bronze/                         # BronzeIngestor (_metadata.file_path + quarentena)
│   ├── config/                         # ConfigLoader (JSON + Widgets + Secrets) & guard anti-SQLi
│   ├── core/                           # Exceções, logger JSON redigido, http_policy, http_client
│   ├── extractors/                     # BaseExtractor(ABC) + 6 extratores (CGU, IBGE, BCB)
│   ├── governance/                     # Comentários Unity Catalog + OPTIMIZE/VACUUM/Time Travel
│   ├── observability/                  # Telemetry, VolumeAnomalyDetector e OpsDeltaWriter
│   ├── quality/                        # DataQualityEngine (WAP), regras e GateRunner (Gates 1–5)
│   └── transformers/                   # SQLRunner parametrizado e SilverUpserter
├── tests/                              # 75 testes unitários (93,69% cobertura em src/)
├── workflows/
│   ├── gov_br_lakehouse_job.json       # Workflow diário Serverless (11 tarefas, 06h00 BRT)
│   └── gov_br_lakehouse_backfill_job.json # Workflow dedicado de backfill histórico (2019–2025)
├── .env.example
├── .gitignore                          # Bloqueia .env, *.key, input/, data/, output/
├── .gitleaks.toml
├── .pre-commit-config.yaml
├── pyproject.toml
├── requirements.txt                    # Runtime enxuto Serverless
└── requirements-dev.txt                # Dependências de dev, testes e segurança
```

---

## 7. Guia Rápido de Execução (Secrets, Workflow & AI/BI)

### 7.1 Setup Local & Validação (CI Espelhado)
```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
pip install -r requirements-dev.txt
pre-commit install

ruff check .
ruff format --check .
pytest -q
```

### 7.2 Provisionamento no Databricks Free Edition
1. **Databricks Secrets (via Databricks CLI, nunca em texto-plano):**
   ```bash
   databricks secrets create-scope gov-br-lakehouse
   databricks secrets put-secret gov-br-lakehouse TRANSPARENCIA_API_KEY
   ```
2. **Catálogo Unity Catalog:** o notebook `00_preflight_ops.py` cria automaticamente `gov_br_lakehouse` (ou usa o catálogo informado via widget `catalog`) e os schemas `landing`, `bronze`, `silver`, `gold_staging`, `gold` e `ops`.
3. **Workflow DAG (11 Tarefas):** importar/atualizar `workflows/gov_br_lakehouse_job.json` apontando para o Databricks Git Folder na branch `main`. Parâmetros padrão:
   - `catalog`: `gov_br_lakehouse`
   - `start_date` / `end_date`: `AUTO` (janela móvel `D-7..D-1` com *Cadence Guard* TTL de 30d/90d para IBGE) ou `DD/MM/YYYY` para backfill
   - `load_mode`: `incremental` (ou `full`)
   - `entities`: `all` (ou lista separada por vírgula, ex.: `bcb_ptax,ibge_ipca`)
4. **AI/BI Dashboard & SQL Alerts v2:** dashboard publicado sobre `gov_br_lakehouse.gold.*` e `gov_br_lakehouse.ops.*` (6 páginas: *Visão Executiva*, *Equidade Regional Per Capita*, *Gargalos de Execução*, *Convênios vs. Emendas*, *Contexto Macroeconômico* e *Painel de DataOps & Observabilidade*), monitorado por 2 alertas SQL agendados às `06:30 BRT`.

---

## 8. Documentação Técnica & Evidências

- [Repositório Completo no GitHub](https://github.com/manueas/data-engineering-databricks) — código-fonte, notebooks, SQL, workflows, testes e evidências.
- [Checklist do Edital & Análise de Senioridade](https://github.com/manueas/data-engineering-databricks/blob/main/docs/CHECKLIST_EDITAL_SENIORIDADE.md) — conformidade 1:1 com o edital, análise Júnior→Pleno→Sênior e auditoria de entregáveis.
- [Plano de Implementação](https://github.com/manueas/data-engineering-databricks/blob/main/docs/PLANO_IMPLEMENTACAO.md) — arquitetura detalhada, matriz HTTP e modelagem.
- [Data System Design](https://github.com/manueas/data-engineering-databricks/blob/main/docs/DATA_SYSTEM_DESIGN.md) — requisitos, volumetria, contratos, cadência/CDC e runbook operacional.
- [Decisões de Arquitetura (ADRs 001–018) & Guia de Arguição](https://github.com/manueas/data-engineering-databricks/blob/main/docs/DECISIONS.md) — trade-offs técnicos e 16 perguntas de banca.
- [Plano de Execução (Épicos & Tasks)](https://github.com/manueas/data-engineering-databricks/blob/main/docs/PLANO_EXECUCAO_EPICOS_TASKS.md) — backlog incremental (E01–E11).
- [Lições Aprendidas](https://github.com/manueas/data-engineering-databricks/blob/main/docs/LESSONS_LEARNED.md) — descobertas reais de APIs, Serverless e Databricks CLI.
- [Índice de Evidências Auditadas](https://github.com/manueas/data-engineering-databricks/blob/main/docs/evidencias/README.md) — DAG de 11 tarefas, histórico de runs (`14/12` → `29/12`), Query Profile (`945 ms`, `0 bytes` spill, Photon), Delta History (`v132–v142`), AI/BI Dashboard (6 páginas) e SQL Alerts v2.
