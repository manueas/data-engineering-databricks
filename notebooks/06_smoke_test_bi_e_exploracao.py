# Databricks notebook source
"""06 - BI Smoke Test: verify the 5 analytical business questions on published Gold tables."""

import sys
from pathlib import Path

_REPO_ROOT = Path.cwd() if (Path.cwd() / "src").exists() else Path.cwd().parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

# COMMAND ----------

from notebooks._common import (  # noqa: E402
    build_runtime_context,
    get_dbutils,
    get_spark,
    register_common_widgets,
    set_task_value,
)
from src.core.logger import get_logger  # noqa: E402

spark = get_spark()
dbutils = globals().get("dbutils") or get_dbutils(spark)
register_common_widgets(dbutils)
settings, obs, ops_writer = build_runtime_context(_REPO_ROOT, dbutils=dbutils, spark=spark)
logger = get_logger("notebook.06_smoke_test_bi_e_exploracao", run_id=settings.run_id)

# COMMAND ----------

smoke_specs = {
    "q1_equidade_regional_uf": (
        "mart_equidade_regional_uf",
        "sigla_uf, qtd_convenios, qtd_emendas, investimento_per_capita_brl",
        "ORDER BY investimento_per_capita_brl DESC LIMIT 10",
    ),
    "q2_gargalos_execucao_orgao": (
        "mart_gargalos_execucao_orgao",
        "nome_orgao, qtd_convenios, pct_execucao_media, qtd_alertas_parados",
        "ORDER BY qtd_alertas_parados DESC LIMIT 10",
    ),
    "q3_erosao_inflacionaria_macro": (
        "dim_macro_mensal",
        "ano_mes, sigla_uf, ipca_mensal_pct, origem_ipca, ptax_media_mensal",
        "ORDER BY ano_mes DESC LIMIT 10",
    ),
    "q4_convenios_vs_emendas_funcao": (
        "mart_convenios_vs_emendas_funcao",
        "ano, sigla_uf, tema_funcao, total_empenhado_emendas_brl, "
        "total_liberado_convenios_uf_ano_brl",
        "LIMIT 10",
    ),
    "q5_execucao_parada_convenios": (
        "fct_convenios",
        "id_convenio, sigla_uf, valor_global_brl, alerta_execucao_parada",
        "WHERE alerta_execucao_parada = TRUE LIMIT 10",
    ),
}

counts: dict[str, int] = {}
for name, (table, cols, clause) in smoke_specs.items():
    table_fqn = settings.fqn(settings.schema_gold, table)
    sql_text = f"SELECT {cols} FROM {table_fqn} {clause}"  # noqa: S608
    with obs.track_step("smoke_test_bi", name) as tracker:
        rows = spark.sql(sql_text).collect()
        tracker.rows_out = len(rows)
        counts[name] = len(rows)

ops_writer.write_layer_step_metrics([m.to_dict() for m in obs.steps])
set_task_value(dbutils, "smoke_test_counts", counts)
logger.info("BI smoke tests completed", extra={"counts": counts})
