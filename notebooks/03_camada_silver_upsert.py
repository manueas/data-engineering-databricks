# Databricks notebook source
"""03 - Silver upsert: Bronze Delta -> Silver Delta via idempotent MERGE INTO + _record_hash."""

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
from src.transformers.silver_upserter import SILVER_TABLE_SPECS, SilverUpserter  # noqa: E402
from src.transformers.sql_runner import SQLRunner  # noqa: E402

spark = get_spark()
dbutils = globals().get("dbutils") or get_dbutils(spark)
register_common_widgets(dbutils)
settings, obs, ops_writer = build_runtime_context(_REPO_ROOT, dbutils=dbutils, spark=spark)
logger = get_logger("notebook.03_camada_silver_upsert", run_id=settings.run_id)

# COMMAND ----------

sql_runner = SQLRunner(spark, settings, sql_root=_REPO_ROOT / "sql")
upserter = SilverUpserter(spark, settings, sql_runner=sql_runner, observability=obs)
results = [upserter.upsert(spec) for spec in SILVER_TABLE_SPECS.values()]

ops_writer.write_layer_step_metrics([m.to_dict() for m in obs.steps])
set_task_value(dbutils, "silver_inserted", sum(r.merge_inserted for r in results))
set_task_value(dbutils, "silver_updated", sum(r.merge_updated for r in results))
logger.info(
    "Silver upsert completed",
    extra={
        "tables": len(results),
        "inserted": sum(r.merge_inserted for r in results),
        "updated": sum(r.merge_updated for r in results),
    },
)
