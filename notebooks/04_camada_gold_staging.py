# Databricks notebook source
"""04 - Gold Staging (WAP Write): materialize Star Schema + 3 Data Marts in gold_staging."""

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
from src.governance.delta_manager import DeltaManager  # noqa: E402
from src.transformers.sql_runner import SQLRunner  # noqa: E402

spark = get_spark()
dbutils = globals().get("dbutils") or get_dbutils(spark)
register_common_widgets(dbutils)
settings, obs, ops_writer = build_runtime_context(_REPO_ROOT, dbutils=dbutils, spark=spark)
logger = get_logger("notebook.04_camada_gold_staging", run_id=settings.run_id)

# COMMAND ----------

sql_runner = SQLRunner(spark, settings, sql_root=_REPO_ROOT / "sql")
manager = DeltaManager(spark, settings)
staging_versions = manager.build_gold_staging(sql_runner, observability=obs)

ops_writer.write_layer_step_metrics([m.to_dict() for m in obs.steps])
set_task_value(dbutils, "gold_staging_tables", list(staging_versions.keys()))
logger.info("Gold staging materialized", extra={"tables": len(staging_versions)})
