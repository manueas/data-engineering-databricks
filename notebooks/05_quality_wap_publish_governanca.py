# Databricks notebook source
"""05 - Gold WAP Audit & Publish: Gate 4, promote to Gold, comments, OPTIMIZE, Time Travel."""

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
from src.bronze.ingestor import QUARANTINE_TABLE  # noqa: E402
from src.core.logger import get_logger  # noqa: E402
from src.governance.catalog_comments import CatalogCommenter  # noqa: E402
from src.governance.delta_manager import GOLD_TABLE_SPECS, DeltaManager  # noqa: E402
from src.observability.ops_writer import OPS_TABLES  # noqa: E402
from src.quality.gate_runner import GateRunner  # noqa: E402
from src.transformers.silver_upserter import (  # noqa: E402
    SILVER_QUARANTINE_TABLE,
    SILVER_TABLE_SPECS,
)

spark = get_spark()
dbutils = globals().get("dbutils") or get_dbutils(spark)
register_common_widgets(dbutils)
settings, obs, ops_writer = build_runtime_context(_REPO_ROOT, dbutils=dbutils, spark=spark)
logger = get_logger("notebook.05_quality_wap_publish_governanca", run_id=settings.run_id)

# COMMAND ----------

# 1) WAP Audit on gold_staging (blocks promotion on CRITICAL failure)
gate_runner = GateRunner(spark, settings, ops_writer=ops_writer)
wap_reports = gate_runner.run_gate("gold_wap", fail_fast=True)

# 2) Promote gold_staging -> gold
manager = DeltaManager(spark, settings)
gold_versions = manager.promote_staging_to_gold(observability=obs)

# 3) Unity Catalog table & column comments
commenter = CatalogCommenter(spark, settings)
comments_applied = commenter.apply_comments()

# 4) Delta maintenance (OPTIMIZE + VACUUM >= retention) across Bronze, Silver, Gold, Ops
bronze_fqns = [settings.fqn(settings.schema_bronze, e) for e in settings.entities] + [
    settings.fqn(settings.schema_bronze, QUARANTINE_TABLE)
]
silver_fqns = [settings.fqn(settings.schema_silver, t) for t in SILVER_TABLE_SPECS] + [
    settings.fqn(settings.schema_silver, SILVER_QUARANTINE_TABLE)
]
gold_fqns = [settings.fqn(settings.schema_gold, spec.entity) for spec in GOLD_TABLE_SPECS]
ops_fqns = [settings.fqn(settings.schema_ops, t) for t in OPS_TABLES]

manager.optimize_and_vacuum(
    bronze_fqns + silver_fqns + gold_fqns + ops_fqns,
    ignore_missing=True,
)

# 5) Landing Zone TTL cleanup (90 days, always preserving latest valid snapshot)
pruned_landing = manager.prune_landing_partitions(retention_days=90)

history_sample = manager.describe_history(
    settings.fqn(settings.schema_gold, "fct_convenios"),
    limit=5,
)
if history_sample:
    manager.read_version_as_of(settings.fqn(settings.schema_gold, "fct_convenios"), 0).count()

ops_writer.write_layer_step_metrics([m.to_dict() for m in obs.steps])
set_task_value(dbutils, "wap_passed", all(r.passed for r in wap_reports))
set_task_value(dbutils, "gold_comments_applied", comments_applied)
set_task_value(dbutils, "gold_versions", gold_versions)
set_task_value(dbutils, "pruned_landing_partitions", len(pruned_landing))
logger.info(
    "Gold WAP publish and governance completed",
    extra={"comments": comments_applied, "pruned_landing": len(pruned_landing)},
)
