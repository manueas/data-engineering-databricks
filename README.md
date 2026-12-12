# Gov-BR Finanças Públicas & Macro Lakehouse

Pipeline de Engenharia de Dados *end-to-end*, resiliente, idempotente e governado no **Databricks Free Edition** (Serverless, Unity Catalog, Delta Lake e Workflows), integrando dados fiscais federais com indicadores demográficos e macroeconômicos do Brasil.

> **Status do Projeto:** Em construção incremental (Épico 1 concluído localmente; entrega oficial prevista para `30/12/2026 - 12h`).

---

## 1. Problema de Negócio

> *"Como os recursos federais alocados via Convênios e Emendas Parlamentares estão sendo distribuídos e efetivamente executados nas UFs e regiões do Brasil em relação à população, à inflação regional realizada (IPCA), às expectativas macroeconômicas de mercado (Focus) e ao câmbio (Dólar PTAX), e onde se concentram os maiores gargalos de execução e erosão inflacionária?"*

A camada **Gold** responde a 5 perguntas táticas de negócio:
1. **Equidade Regional (*Per Capita*):** quais UFs e regiões recebem mais e menos recursos federais por habitante?
2. **Eficiência e Gargalos de Execução:** qual a taxa de liberação ponderada por órgão e tipo de instrumento, e onde estão os convênios parados (`0%` liberado)?
3. **Impacto Macroeconômico e Erosão Inflacionária:** qual o valor em Dólar (PTAX), o cenário inflacionário regional (IPCA realizado vs. expectativa Focus) e a perda estimada nos saldos pendentes?
4. **Convênios vs. Emendas Parlamentares:** como se compara a execução orçamentária entre Convênios e Emendas por função de governo e UF?
5. **Concentração e Recorrência:** quais convenentes e órgãos concentram maior recorrência e fatia acumulada dos recursos?

---

## 2. Arquitetura & Stack (Databricks-Native First)

O projeto adota **Unity Catalog em 3 níveis** (`<catalog>.<schema>.<table>`), usando `workspace` como catálogo padrão parametrizável via widget (adequado às restrições de *External Location* do Databricks Free Edition) e **5 schemas dedicados**: `landing`, `bronze`, `silver`, `gold` e `ops`.

```mermaid
flowchart LR
    API["6 APIs HTTPS 443<br/>(CGU, IBGE, BCB)"] --> L["landing<br/>(UC Volume: ano/mes/dia + _manifest.json)"]
    L --> B["bronze<br/>(Delta + _metadata.file_path + Quarentena)"]
    B --> S["silver<br/>(MERGE INTO + _record_hash + LGPD)"]
    S --> G["gold<br/>(Star Schema + 3 Data Marts + WAP)"]
    G --> BI["AI/BI Dashboard & SQL Alerts"]
    L & B & S & G -.-> O["ops<br/>(4 Tabelas Delta de Observabilidade)"]
```

- **Resiliência & Governança:** cliente HTTP com *rate limiting*, *circuit breaker*, política *catch-all* de status HTTP, guarda anti-loop SHA-256 na paginação, Write-Audit-Publish (WAP) com integridade referencial, `Liquid Clustering (CLUSTER BY)`, `OPTIMIZE`, `VACUUM` e Time Travel.
- **Orquestração Serverless:** Workflow DAG com 11 tarefas (incluindo *Inter-Task Gates* fail-fast) e execução diária às `06h00 BRT`.

---

## 3. Fontes de Dados (3 Domínios, 6 Endpoints)

| Domínio | Fonte / Endpoint | Autenticação | Papel no Star Schema |
| :--- | :--- | :---: | :--- |
| **Finanças Públicas** | CGU — Convênios (`/api-de-dados/convenios`) | `chave-api-dados` | Fato Principal (`fct_convenios`) |
| **Finanças Públicas** | CGU — Emendas (`/api-de-dados/emendas`) | `chave-api-dados` | Fato Complementar (`fct_emendas`) |
| **Geografia** | IBGE — Localidades / Municípios | Pública | Dimensão Geográfica (`dim_geografia`) |
| **Demografia** | IBGE SIDRA — População Censo 2022 (Tab. 4714) | Pública | Enriquecimento `dim_geografia` |
| **Inflação Regional** | IBGE SIDRA — IPCA Regional (Tab. 7060) | Pública | Dimensão Macro (`dim_macro_mensal`) |
| **Macroeconomia** | BCB — SGS Série 1 (PTAX) & Olinda Focus | Pública | Dimensão Macro (`dim_macro_mensal`) |

---

## 4. Estrutura do Repositório

```text
data-engineering-databricks/
├── .github/
│   ├── pull_request_template.md
│   └── workflows/
│       ├── ci.yml                  # Lint, contratos JSON/SQL, Gitleaks, Bandit, pip-audit, pytest
│       └── cd-databricks.yml       # Sync automático do Databricks Git Folder na main
├── docs/                           # Documentação viva (ADRs, System Design, Plano e Lições)
├── .env.example
├── .gitignore
├── .pre-commit-config.yaml
├── pyproject.toml
├── requirements.txt                # Runtime enxuto para Databricks Serverless
└── requirements-dev.txt            # Dependências de desenvolvimento, testes e segurança
```

*(Módulos em construção nos próximos épicos: `config/apis/`, `src/`, `sql/`, `notebooks/`, `workflows/` e `tests/`.)*

---

## 5. Setup Local (Desenvolvimento & Segurança Shift-Left)

### Ambiente Virtual e Ferramentas
```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
pip install -r requirements-dev.txt
pre-commit install
```

### Verificações Locais
```bash
ruff check .
ruff format --check .
pre-commit run --all-files
```

> **Segurança de Credenciais:** a chave `TRANSPARENCIA_API_KEY` **nunca** deve ser versionada no Git nem passada em widgets texto-plano. No Databricks, ela é lida exclusivamente via **Databricks Secrets** (`dbutils.secrets.get`). O arquivo `.env` (ignorado pelo `.gitignore`) destina-se apenas a testes unitários locais.

---

## 6. Documentação Técnica (`docs/`)

- [Plano de Implementação](docs/PLANO_IMPLEMENTACAO.md) — arquitetura detalhada, matriz de fallbacks HTTP e modelagem.
- [Data System Design](docs/DATA_SYSTEM_DESIGN.md) — requisitos, volumetria, diagramas, contratos e runbook.
- [Decisões de Arquitetura (ADRs)](docs/DECISIONS.md) — registro de decisões técnicas e guia de arguição.
- [Plano de Execução (Épicos & Tasks)](docs/PLANO_EXECUCAO_EPICOS_TASKS.md) — backlog incremental (E01–E08).
- [Lições Aprendidas](docs/LESSONS_LEARNED.md) — descobertas reais de APIs e particularidades Serverless.
