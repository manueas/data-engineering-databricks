# Evidências Técnicas — Gov-BR Finanças Públicas & Macro Lakehouse

Este diretório reúne as provas técnicas de execução, governança, tuning e visualização exigidas nos épicos **E06**, **E07** e **E08**.

## 1. Recursos Criados e Validados via CLI/API

- **Catálogo Unity Catalog isolado:** `gov_br_lakehouse` (schemas: `landing`, `bronze`, `silver`, `gold`, `gold_staging`, `ops`; Volume: `/Volumes/gov_br_lakehouse/landing/raw_apis`)
- **Workflow Job (11 tasks):** `job_id = 734755487599845` (`gov-br-lakehouse-daily-pipeline`, agendamento `0 0 6 * * ?` `America/Sao_Paulo` `UNPAUSED`)
- **Último run validado após fix do `OpsWriter`:** `run_id = 181081080868607` (`11/11` tasks `TERMINATED / SUCCESS` em 8m47s)
- **Delta Time Travel & Liquid Clustering (`gov_br_lakehouse.gold.fct_convenios`):**
  - Versão `29`: `OPTIMIZE` com `clusterBy = ["sigla_uf", "ano_mes"]`
  - Versão `30`: `LIQUID TAGGING` (`numFilesTagged = 1`)
  - Versão `31–32`: `VACUUM` (`Databricks-Runtime/19.17.x-aarch64-photon-scala2.13`)
- **Databricks SQL Alerts (`T7.2`):**
  - `[Gov-BR Lakehouse] Falha na Execução do Pipeline` (`alert_id = b5067a6f-6961-479f-a0a8-1053fdba3d8b`, query `4e3df474-12d1-4722-af8e-c8d7bd612b59` sobre `gov_br_lakehouse.ops.pipeline_run_audit`)
  - `[Gov-BR Lakehouse] Falha Crítica de Data Quality (WAP)` (`alert_id = d79deebb-ea19-4b49-8c52-aec2cd5402fc`, query `36598912-a1a3-449c-ad8b-3fe208655907` sobre `gov_br_lakehouse.ops.data_quality_history`)

## 2. Checklist de Prints na UI do Databricks (`T7.3` e `T7.4`)

Salve os prints abaixo nesta pasta (`docs/evidencias/`) com estes nomes sugeridos:

- [ ] `01_workflow_dag_11_tasks.png` — DAG de 11 tarefas 100% verde + *Job Run Timeline* (`Jobs & Pipelines → gov-br-lakehouse-daily-pipeline → Runs`)
- [ ] `02_delta_history_time_travel.png` — `Catalog Explorer → gov_br_lakehouse.gold.fct_convenios → History` (mostrando `OPTIMIZE`, `LIQUID TAGGING`, `VACUUM`)
- [ ] `03_query_profile_photon_tuning.png` — `Query History → Query Profile` de uma consulta analítica na Gold (Photon habilitado, *Files Pruned / Data Skipping*, `0 Spill to Disk`)
- [ ] `04_aibi_dashboard_executivo.png` — **Databricks AI/BI Dashboard** publicado (abas de negócio sobre `gov_br_lakehouse.gold.*`)
- [ ] `05_aibi_dashboard_dataops.png` — Aba **DataOps** do AI/BI Dashboard sobre `gov_br_lakehouse.ops.*`
- [ ] `06_sql_alerts_configurados.png` — Tela `Alerts` mostrando os 2 alertas configurados e ativos
