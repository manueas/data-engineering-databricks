# Databricks notebook source
"""07 - Ops Audit Summary (run_if=ALL_DONE): record final run status in ops.pipeline_run_audit."""

import sys
from datetime import UTC, datetime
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
)
from src.core.logger import get_logger  # noqa: E402

spark = get_spark()
dbutils = globals().get("dbutils") or get_dbutils(spark)
register_common_widgets(dbutils)
settings, obs, ops_writer = build_runtime_context(_REPO_ROOT, dbutils=dbutils, spark=spark)
logger = get_logger("notebook.07_ops_audit_summary", run_id=settings.run_id)

# COMMAND ----------

step_metrics_fqn = ops_writer.table_fqn("layer_step_metrics")
dq_history_fqn = ops_writer.table_fqn("data_quality_history")

failed_steps = 0
failed_critical_dq = 0
duration_seconds = 0.0

from pyspark.sql import functions as F  # noqa: E402

try:
    if spark.catalog.tableExists(step_metrics_fqn):
        run_steps = spark.table(step_metrics_fqn).filter(F.col("run_id") == settings.run_id)
        failed_steps = run_steps.filter(F.col("status") == "FAILED").count()
        total_ms = run_steps.agg(F.coalesce(F.sum("duration_ms"), F.lit(0.0))).collect()[0][0]
        duration_seconds = round(float(total_ms) / 1000.0, 2)
    if spark.catalog.tableExists(dq_history_fqn):
        failed_critical_dq = (
            spark.table(dq_history_fqn)
            .filter(
                (F.col("run_id") == settings.run_id)
                & (F.col("passed") == F.lit(False))
                & (F.col("severity").isin("CRITICAL", "ERROR"))
            )
            .count()
        )
except Exception as exc:
    logger.warning(f"Unable to query upstream ops tables: {exc}")

final_status = "FAILED" if (failed_steps > 0 or failed_critical_dq > 0) else "SUCCESS"
sla_compliant = final_status == "SUCCESS" and duration_seconds <= 1800.0

audit_record = {
    "run_id": settings.run_id,
    "catalog": settings.catalog,
    "schema_prefix": settings.schema_prefix,
    "load_mode": settings.load_mode,
    "start_date": settings.start_date.isoformat(),
    "end_date": settings.end_date.isoformat(),
    "entities": ",".join(settings.entities),
    "failed_steps": failed_steps,
    "failed_critical_dq": failed_critical_dq,
    "duration_seconds": duration_seconds,
    "sla_compliant": sla_compliant,
    "status": final_status,
    "recorded_at_utc": datetime.now(UTC).isoformat(),
}
ops_writer.write_pipeline_run_audit(audit_record)
logger.info("Pipeline run audit recorded", extra={"audit": audit_record})
