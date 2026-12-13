"""Fail-safe writer for the four ops.* observability Delta tables."""

from __future__ import annotations

from dataclasses import asdict, is_dataclass
from typing import Any

from src.config.settings import validate_sql_identifier
from src.core.logger import get_logger

OPS_TABLES = frozenset(
    {
        "pipeline_run_audit",
        "layer_step_metrics",
        "api_call_telemetry",
        "data_quality_history",
    }
)


def _has_inferable_value(value: Any) -> bool:
    """Return False for None or empty containers that Spark Connect cannot type-infer."""
    if value is None:
        return False
    return not (isinstance(value, list | dict | set | tuple) and len(value) == 0)


def _normalize_rows(records: list[Any]) -> list[dict[str, Any]]:
    """Convert dataclass instances or mappings into plain dictionaries."""
    rows: list[dict[str, Any]] = []
    for item in records:
        if is_dataclass(item) and not isinstance(item, type):
            rows.append(asdict(item))
        elif isinstance(item, dict):
            rows.append(dict(item))
        else:
            raise TypeError(f"Unsupported ops record type: {type(item).__name__}")
    inferable_keys = {k for row in rows for k, v in row.items() if _has_inferable_value(v)}
    return [{k: v for k, v in row.items() if k in inferable_keys} for row in rows]


class OpsWriter:
    """Fail-safe Delta table writer for ops.* observability records."""

    def __init__(
        self,
        spark: Any | None = None,
        *,
        catalog: str = "workspace",
        schema: str = "ops",
    ) -> None:
        self._spark = spark
        self._catalog = validate_sql_identifier(catalog, label="catalog")
        self._schema = validate_sql_identifier(schema, label="schema")
        self._logger = get_logger(__name__)

    def table_fqn(self, table: str) -> str:
        """Return validated 3-level Unity Catalog name for an ops table."""
        safe_table = validate_sql_identifier(table, label="table")
        if safe_table not in OPS_TABLES:
            raise ValueError(f"Unknown ops table: {safe_table!r}")
        return f"{self._catalog}.{self._schema}.{safe_table}"

    def write(self, table: str, records: list[Any]) -> bool:
        """Append records to ops.<table> without raising on transient Spark errors."""
        fqn = self.table_fqn(table)
        if not records:
            return True
        if self._spark is None:
            self._logger.info(
                f"Skipping Spark write to {fqn} (spark=None)",
                extra={"table": fqn, "record_count": len(records)},
            )
            return False

        try:
            rows = _normalize_rows(records)
            df = self._spark.createDataFrame(rows)
            df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(fqn)
            return True
        except Exception as exc:
            self._logger.warning(
                f"Fail-safe OpsWriter suppressed error writing to {fqn}: {exc}",
                extra={"table": fqn, "record_count": len(records)},
            )
            return False

    def write_pipeline_run_audit(self, record: dict[str, Any] | Any) -> bool:
        """Write a single run summary to ops.pipeline_run_audit."""
        return self.write("pipeline_run_audit", [record])

    def write_layer_step_metrics(self, records: list[Any]) -> bool:
        """Write step-level volume/freshness metrics to ops.layer_step_metrics."""
        return self.write("layer_step_metrics", records)

    def write_api_call_telemetry(self, records: list[Any]) -> bool:
        """Write HTTP client telemetry to ops.api_call_telemetry."""
        return self.write("api_call_telemetry", records)

    def write_data_quality_history(self, records: list[Any]) -> bool:
        """Write Quality Gate check results to ops.data_quality_history."""
        return self.write("data_quality_history", records)
