"""Shared notebook bootstrap, widget registration, and runtime context helpers."""

from __future__ import annotations

import contextlib
from pathlib import Path
from typing import Any

from src.config.settings import PipelineSettings
from src.observability.ops_writer import OpsWriter
from src.observability.telemetry import ObservabilityContext


def get_dbutils(spark: Any = None) -> Any:
    """Resolve Databricks dbutils via Spark Connect runtime or DBUtils fallback."""
    with contextlib.suppress(Exception):
        from databricks.sdk.runtime import dbutils as sdk_dbutils  # type: ignore[import-not-found]

        if sdk_dbutils is not None:
            return sdk_dbutils
    with contextlib.suppress(Exception):
        from pyspark.dbutils import DBUtils  # type: ignore[import-not-found]

        if spark is not None:
            return DBUtils(spark)
    return None


def get_spark() -> Any:
    """Return the active SparkSession in Databricks Serverless."""
    from pyspark.sql import SparkSession  # type: ignore[import-not-found]

    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


def register_common_widgets(dbutils: Any, *, extra: dict[str, str] | None = None) -> None:
    """Register standard pipeline widgets with safe defaults."""
    if dbutils is None:
        return
    defaults = {
        "catalog": "gov_br_lakehouse",
        "schema_prefix": "",
        "start_date": "AUTO",
        "end_date": "AUTO",
        "load_mode": "incremental",
        "entities": "all",
        "max_pages_override": "",
        "run_id": "",
    }
    if extra:
        defaults.update(extra)
    for name, default in defaults.items():
        dbutils.widgets.text(name, default, name)


def build_runtime_context(
    repo_root: Path,
    dbutils: Any = None,
    spark: Any = None,
) -> tuple[PipelineSettings, ObservabilityContext, OpsWriter]:
    """Build PipelineSettings, ObservabilityContext, and OpsWriter for a notebook run."""
    settings = PipelineSettings.from_runtime(
        config_dir=repo_root / "config" / "apis",
        dbutils=dbutils,
    )
    obs = ObservabilityContext(run_id=settings.run_id, catalog=settings.catalog)
    ops_writer = OpsWriter(spark, catalog=settings.catalog, schema=settings.schema_ops)
    return settings, obs, ops_writer


def set_task_value(dbutils: Any, key: str, value: Any) -> None:
    """Safely publish a Databricks Workflow taskValue when running inside a Job."""
    if dbutils is None:
        return
    with contextlib.suppress(Exception):
        dbutils.jobs.taskValues.set(key=key, value=value)
