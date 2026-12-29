# Evidências Técnicas — Gov-BR Finanças Públicas & Macro Lakehouse

Este diretório reúne as provas técnicas de execução, governança, tuning e visualização do pipeline em produção no Databricks Free Edition.

## 1. Recursos Criados e Validados via CLI/API

- **Catálogo Unity Catalog isolado:** `gov_br_lakehouse` (schemas: `landing`, `bronze`, `silver`, `gold`, `gold_staging`, `ops`; Volume: `/Volumes/gov_br_lakehouse/landing/raw_apis`)
- **Workflow Job (11 tasks):** `job_id = 734755487599845` (`gov-br-lakehouse-daily-pipeline`, agendamento `0 0 6 * * ?` `America/Sao_Paulo` `UNPAUSED`)
- **Último run validado (`29/12/2026`):** `run_id = 461110378248821` (`11/11` tasks concluídas com sucesso, `duration_seconds = 355.45`, `sla_compliant = true`, `13/13` regras `schema_contract` aprovadas e `22` checagens `volume_anomaly` registradas, somando-se às 6 execuções agendadas consecutivas `14/12` → `19/12` e à rodada anterior `1113933740727459` 100% `Succeeded`)
- **Delta Time Travel & Liquid Clustering (`gov_br_lakehouse.gold.fct_convenios`):**
  - Versões `132–142` (`13/12` → `29/12/2026`) visíveis no `Catalog Explorer → History` (`CREATE OR REPLACE TABLE`, `SET TBLPROPERTIES`, `CHANGE COLUMN`, `OPTIMIZE` com `clusterBy = ["sigla_uf", "ano_mes"]`, `LIQUID TAGGING`, `VACUUM`)
- **Query Profile (Serverless Photon):**
  - `statement_id = 01f1f728-5453-11e2-bc87-f0c04ceb9c10`: `945 ms` wall-clock, `18 ms` task time, `39%` em Photon, `100%` cache hit, `0 bytes` spill to disk.
- **Databricks AI/BI Dashboard:**
  - `dashboard_id = 01f1f7085ea61e528bc54667bc79c9a8` (`Finanças Públicas` — 6 páginas: 5 de negócio + 1 DataOps)
- **Databricks SQL Alerts (Alerts v2, agendamento `06:30 BRT`):**
  - `[Gov-BR Lakehouse] Falha na Execução do Pipeline` (`alert_id = 4072924280311587` sobre `gov_br_lakehouse.ops.pipeline_run_audit`)
  - `[Gov-BR Lakehouse] Falha Crítica de Data Quality (WAP)` (`alert_id = 4072924280311588` sobre `gov_br_lakehouse.ops.data_quality_history`)

## 2. Evidências Salvas

- [x] `01_workflow_dag_11_tasks.jpg` — DAG visual de 11 tarefas
- [x] `01_workflow_run_timeline.png` — *Job Run Timeline* das 11 tarefas
- [x] `01_workflow_runs_history.jpg` — Histórico contínuo de execuções do Job (`14/12` → `29/12/2026`, `100% Succeeded`)
- [x] `02_unity_catalog_gov_br_lakehouse.jpg` — Catálogo `gov_br_lakehouse` isolado com 8 schemas
- [x] `02_delta_history_time_travel.jpg` — `Catalog Explorer → gov_br_lakehouse.gold.fct_convenios → History` (versões `132–142`, até `29/12/2026`)
- [x] `03_query_profile_photon_tuning.jpg` — `Query History → Query Profile` (Photon, `0 bytes` spill to disk)
- [x] `04_aibi_p1_visao_executiva.jpg` — AI/BI Dashboard Página 1 (Visão Executiva)
- [x] `04_aibi_p2_equidade_per_capita.jpg` — AI/BI Dashboard Página 2 (Equidade Regional Per Capita)
- [x] `04_aibi_p3_gargalos_orgao.jpg` — AI/BI Dashboard Página 3 (Gargalos & Erosão Inflacionária)
- [x] `04_aibi_p4_convenios_vs_emendas.jpg` — AI/BI Dashboard Página 4 (Convênios vs. Emendas por Função/Região)
- [x] `04_aibi_p5_contexto_macro.jpg` — AI/BI Dashboard Página 5 (IPCA Realizado vs. Focus, PTAX & Cobertura)
- [x] `05_aibi_p6_dataops_observabilidade.jpg` — AI/BI Dashboard Página 6 (DataOps & Observabilidade 4/4 `ops.*`)
- [x] `06_sql_alerts_configurados.png` — Tela `Alerts` com os 2 alertas configurados e agendados (`06:30 BRT`)
