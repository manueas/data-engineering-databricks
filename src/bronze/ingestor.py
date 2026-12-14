"""Idempotent Bronze layer ingestor with corrupt-record quarantine and Delta audit."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

from src.config.settings import PipelineSettings, validate_sql_identifier
from src.core.exceptions import StorageError
from src.core.logger import get_logger
from src.extractors.base import find_fresh_manifest
from src.observability.telemetry import ObservabilityContext

QUARANTINE_TABLE = "_quarantine_corrupt_records"


@dataclass(frozen=True)
class BronzeIngestionResult:
    """Summary of a single entity Bronze ingestion."""

    entity: str
    target_table: str
    quarantine_table: str
    extraction_date: str
    rows_in: int
    rows_out: int
    rows_quarantined: int
    delta_version: int | None = None


def _default_spark_functions() -> Any:
    """Import pyspark.sql.functions lazily so unit tests run without Spark."""
    from pyspark.sql import functions as F  # noqa: N812

    return F


def extract_latest_delta_version(spark: Any, table_fqn: str) -> int | None:
    """Return the latest Delta log version for a table, or None if unavailable."""
    try:
        rows = spark.sql(f"DESCRIBE HISTORY {table_fqn} LIMIT 1").collect()
    except Exception:
        return None
    if not rows:
        return None
    row = rows[0]
    raw_version = row["version"] if isinstance(row, dict) else getattr(row, "version", None)
    return int(raw_version) if raw_version is not None else None


def build_retention_properties_sql(table_fqn: str, retention_days: int) -> str:
    """Build ALTER TABLE statement enforcing Delta Time Travel retention properties."""
    interval = f"interval {retention_days} days"
    return (
        f"ALTER TABLE {table_fqn} SET TBLPROPERTIES ("
        f"'delta.logRetentionDuration' = '{interval}', "
        f"'delta.deletedFileRetentionDuration' = '{interval}'"
        f")"
    )


class BronzeIngestor:
    """Read raw Landing JSON files into Bronze Delta tables with quarantine and audit."""

    def __init__(
        self,
        spark: Any,
        settings: PipelineSettings,
        *,
        observability: ObservabilityContext | None = None,
        spark_functions: Any = None,
    ) -> None:
        self._spark = spark
        self._settings = settings
        self._obs = observability
        self._f = spark_functions or _default_spark_functions()
        self._logger = get_logger(__name__, run_id=settings.run_id)

    def _source_path(self, entity: str, extraction_date: date) -> str:
        safe_entity = validate_sql_identifier(entity, label="entity")
        if self._settings.load_mode == "full":
            return f"{self._settings.landing_base_path()}/{safe_entity}"
        return self._settings.landing_entity_path(safe_entity, extraction_date)

    def _read_landing_json(self, entity: str, extraction_date: date) -> Any:
        path = self._source_path(entity, extraction_date)
        reader = (
            self._spark.read.option("multiLine", "true")
            .option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", "_corrupt_record")
        )
        if self._settings.load_mode == "full":
            reader = reader.option("recursiveFileLookup", "true")
        return reader.option("pathGlobFilter", "*.json").json(path)

    def _commit_metadata(self, entity: str) -> str:
        return json.dumps(
            {
                "run_id": self._settings.run_id,
                "layer": "bronze",
                "entity": entity,
                "load_mode": self._settings.load_mode,
            },
            sort_keys=True,
        )

    def _enrich_metadata(self, df: Any, entity: str, extraction_date_iso: str) -> Any:
        f = self._f
        return (
            df.withColumn("_ingested_at_utc", f.current_timestamp())
            .withColumn("_source_api", f.lit(entity))
            .withColumn("_source_file", f.col("_metadata.file_path"))
            .withColumn("_run_id", f.lit(self._settings.run_id))
            .withColumn("_extraction_date", f.lit(extraction_date_iso))
        )

    def _write_quarantine(
        self,
        corrupt_df: Any,
        quarantine_fqn: str,
        entity: str,
        extraction_date_iso: str,
    ) -> None:
        f = self._f
        payload_df = corrupt_df.select(
            f.lit(self._settings.run_id).alias("_run_id"),
            f.lit(entity).alias("_source_api"),
            f.lit(extraction_date_iso).alias("_extraction_date"),
            f.current_timestamp().alias("_ingested_at_utc"),
            f.col("_metadata.file_path").alias("_source_file"),
            f.col("_corrupt_record").alias("raw_corrupt_record"),
        )
        (
            payload_df.write.format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .option("userMetadata", self._commit_metadata(entity))
            .saveAsTable(quarantine_fqn)
        )

    def _write_bronze(
        self,
        valid_df: Any,
        target_fqn: str,
        entity: str,
        extraction_date_iso: str,
    ) -> None:
        writer = (
            valid_df.write.format("delta")
            .mode("overwrite")
            .option("mergeSchema", "true")
            .option("userMetadata", self._commit_metadata(entity))
        )
        if self._settings.load_mode == "incremental":
            writer = writer.option("replaceWhere", f"_extraction_date = '{extraction_date_iso}'")
        writer.saveAsTable(target_fqn)
        self._spark.sql(
            build_retention_properties_sql(target_fqn, self._settings.time_travel_retention_days)
        )

    def ingest_entity(
        self,
        entity: str,
        *,
        extraction_date: date | None = None,
    ) -> BronzeIngestionResult:
        """Ingest one Landing entity into Bronze Delta with quarantine and Time Travel audit."""
        safe_entity = validate_sql_identifier(entity, label="entity")
        ref_date = extraction_date or self._settings.end_date
        extraction_date_iso = ref_date.isoformat()
        target_fqn = self._settings.fqn(self._settings.schema_bronze, safe_entity)
        quarantine_fqn = self._settings.fqn(self._settings.schema_bronze, QUARANTINE_TABLE)

        if self._obs is not None:
            with self._obs.track_step("bronze", safe_entity) as tracker:
                result = self._run_ingest(
                    safe_entity,
                    ref_date,
                    extraction_date_iso,
                    target_fqn,
                    quarantine_fqn,
                )
                tracker.rows_in = result.rows_in
                tracker.rows_out = result.rows_out
                tracker.rows_quarantined = result.rows_quarantined
                tracker.delta_version = result.delta_version
                return result

        return self._run_ingest(
            safe_entity,
            ref_date,
            extraction_date_iso,
            target_fqn,
            quarantine_fqn,
        )

    def _should_skip_by_cadence(self, entity: str, ref_date: date, target_fqn: str) -> bool:
        if self._settings.load_mode != "incremental":
            return False
        api_cfg = self._settings.api_configs.get(entity)
        if api_cfg is None or api_cfg.refresh_cadence_days <= 0:
            return False
        if Path(self._source_path(entity, ref_date)).is_dir():
            return False
        entity_root = Path(self._settings.landing_base_path()) / entity
        fresh_dir = find_fresh_manifest(entity_root, ref_date, api_cfg.refresh_cadence_days)
        return fresh_dir is not None and bool(self._spark.catalog.tableExists(target_fqn))

    def _run_ingest(
        self,
        entity: str,
        ref_date: date,
        extraction_date_iso: str,
        target_fqn: str,
        quarantine_fqn: str,
    ) -> BronzeIngestionResult:
        if self._should_skip_by_cadence(entity, ref_date, target_fqn):
            delta_version = extract_latest_delta_version(self._spark, target_fqn)
            self._logger.info(
                f"Skipping Bronze ingestion for {entity} (Landing skipped by cadence)",
                extra={
                    "entity": entity,
                    "target_table": target_fqn,
                    "delta_version": delta_version,
                },
            )
            return BronzeIngestionResult(
                entity=entity,
                target_table=target_fqn,
                quarantine_table=quarantine_fqn,
                extraction_date=extraction_date_iso,
                rows_in=0,
                rows_out=0,
                rows_quarantined=0,
                delta_version=delta_version,
            )

        f = self._f
        try:
            raw_df = self._read_landing_json(entity, ref_date)
            total_rows = int(raw_df.count())

            if "_corrupt_record" in raw_df.columns:
                corrupt_df = raw_df.filter(f.col("_corrupt_record").isNotNull())
                quarantined_rows = int(corrupt_df.count())
                if quarantined_rows > 0:
                    self._write_quarantine(corrupt_df, quarantine_fqn, entity, extraction_date_iso)
                    self._logger.warning(
                        f"Quarantined {quarantined_rows} corrupt records for bronze.{entity}",
                        extra={
                            "entity": entity,
                            "rows_quarantined": quarantined_rows,
                            "quarantine_table": quarantine_fqn,
                        },
                    )
                valid_df = raw_df.filter(f.col("_corrupt_record").isNull()).drop("_corrupt_record")
            else:
                quarantined_rows = 0
                valid_df = raw_df

            valid_rows = total_rows - quarantined_rows
            enriched_df = self._enrich_metadata(valid_df, entity, extraction_date_iso)
            self._write_bronze(enriched_df, target_fqn, entity, extraction_date_iso)
            delta_version = extract_latest_delta_version(self._spark, target_fqn)
        except Exception as exc:
            raise StorageError(f"Failed Bronze ingestion for {entity}: {exc}") from exc

        self._logger.info(
            f"Ingested {valid_rows} rows into {target_fqn} (delta_version={delta_version})",
            extra={
                "entity": entity,
                "target_table": target_fqn,
                "rows_in": total_rows,
                "rows_out": valid_rows,
                "rows_quarantined": quarantined_rows,
                "delta_version": delta_version,
            },
        )
        return BronzeIngestionResult(
            entity=entity,
            target_table=target_fqn,
            quarantine_table=quarantine_fqn,
            extraction_date=extraction_date_iso,
            rows_in=total_rows,
            rows_out=valid_rows,
            rows_quarantined=quarantined_rows,
            delta_version=delta_version,
        )
