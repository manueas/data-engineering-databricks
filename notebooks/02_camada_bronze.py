# Databricks notebook source
"""02 - Bronze ingestion: Landing JSON -> Delta Bronze with _metadata.file_path and quarantine."""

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
from src.bronze.ingestor import BronzeIngestor  # noqa: E402
from src.core.logger import get_logger  # noqa: E402

spark = get_spark()
dbutils = globals().get("dbutils") or get_dbutils(spark)
register_common_widgets(dbutils)
settings, obs, ops_writer = build_runtime_context(_REPO_ROOT, dbutils=dbutils, spark=spark)
logger = get_logger("notebook.02_camada_bronze", run_id=settings.run_id)

# COMMAND ----------

ingestor = BronzeIngestor(spark, settings, observability=obs)
results = [ingestor.ingest_entity(entity) for entity in settings.entities]

ops_writer.write_layer_step_metrics([m.to_dict() for m in obs.steps])
set_task_value(dbutils, "bronze_rows_out", sum(r.rows_out for r in results))
set_task_value(dbutils, "bronze_rows_quarantined", sum(r.rows_quarantined for r in results))
logger.info("Bronze ingestion completed", extra={"entities": len(results)})
