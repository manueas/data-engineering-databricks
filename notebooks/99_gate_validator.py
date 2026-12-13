# Databricks notebook source
"""99 - Inter-task Quality Gate validator (Gates 1, 2, 3, and 4)."""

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
from src.quality.gate_runner import GateRunner  # noqa: E402

spark = get_spark()
dbutils = globals().get("dbutils") or get_dbutils(spark)
register_common_widgets(dbutils, extra={"gate_name": "gate_01_landing"})
settings, obs, ops_writer = build_runtime_context(_REPO_ROOT, dbutils=dbutils, spark=spark)
logger = get_logger("notebook.99_gate_validator", run_id=settings.run_id)

gate_name = dbutils.widgets.get("gate_name").strip() if dbutils is not None else "gate_01_landing"

# COMMAND ----------

runner = GateRunner(spark, settings, ops_writer=ops_writer)
entities = list(settings.entities) if gate_name in {"gate_01_landing", "gate_02_bronze"} else None
report = runner.run_gate(gate_name, entities=entities, fail_fast=True)

set_task_value(dbutils, f"{gate_name}_passed", report.passed)
set_task_value(dbutils, f"{gate_name}_checks", len(report.results))
logger.info(
    f"Gate {gate_name} passed",
    extra={"checks": len(report.results), "critical_failures": report.critical_failures},
)
