"""Idempotent Silver layer upserter using Delta MERGE INTO, _record_hash, and CDF."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from src.bronze.ingestor import extract_latest_delta_version
from src.config.settings import PipelineSettings, validate_sql_identifier
from src.core.exceptions import StorageError
from src.core.logger import get_logger
from src.observability.telemetry import ObservabilityContext
from src.transformers.sql_runner import SQLRunner, split_sql_statements


@dataclass(frozen=True)
class SilverTableSpec:
    """Declarative specification for a Silver Delta table."""

    entity: str
    sql_file: str
    primary_keys: tuple[str, ...]
    cluster_by: tuple[str, ...]


SILVER_TABLE_SPECS: dict[str, SilverTableSpec] = {
    "convenios": SilverTableSpec(
        entity="convenios",
        sql_file="silver/01_convenios.sql",
        primary_keys=("id_convenio",),
        cluster_by=("sigla_uf", "data_inicio_vigencia"),
    ),
    "emendas": SilverTableSpec(
        entity="emendas",
        sql_file="silver/02_emendas.sql",
        primary_keys=("codigo_emenda",),
        cluster_by=("ano", "sigla_uf"),
    ),
    "ibge_localidades_pop": SilverTableSpec(
        entity="ibge_localidades_pop",
        sql_file="silver/03_ibge_localidades_pop.sql",
        primary_keys=("codigo_municipio_ibge",),
        cluster_by=("sigla_uf",),
    ),
    "ibge_ipca_regional": SilverTableSpec(
        entity="ibge_ipca_regional",
        sql_file="silver/04_ibge_ipca_regional.sql",
        primary_keys=("ano_mes", "codigo_localidade_ibge"),
        cluster_by=("ano_mes", "sigla_uf"),
    ),
    "bcb_dolar_mensal": SilverTableSpec(
        entity="bcb_dolar_mensal",
        sql_file="silver/05_bcb_dolar_mensal.sql",
        primary_keys=("ano_mes",),
        cluster_by=("ano_mes",),
    ),
    "bcb_focus_mensal": SilverTableSpec(
        entity="bcb_focus_mensal",
        sql_file="silver/06_bcb_focus_mensal.sql",
        primary_keys=("indicador", "data_referencia", "data_pesquisa"),
        cluster_by=("data_referencia", "indicador"),
    ),
}


@dataclass(frozen=True)
class SilverUpsertResult:
    """Summary of a Silver MERGE INTO execution."""

    entity: str
    target_table: str
    rows_staged: int
    merge_inserted: int
    merge_updated: int
    delta_version: int | None = None
    created_table: bool = False


def build_silver_tblproperties_sql(table_fqn: str, retention_days: int) -> str:
    """Build ALTER TABLE statement enabling Change Data Feed and Time Travel retention."""
    interval = f"interval {retention_days} days"
    return (
        f"ALTER TABLE {table_fqn} SET TBLPROPERTIES ("
        f"'delta.enableChangeDataFeed' = 'true', "
        f"'delta.logRetentionDuration' = '{interval}', "
        f"'delta.deletedFileRetentionDuration' = '{interval}'"
        f")"
    )


def build_merge_sql(target_fqn: str, source_view: str, primary_keys: tuple[str, ...]) -> str:
    """Build idempotent MERGE INTO SQL keyed on primary_keys and _record_hash."""
    if not primary_keys:
        raise ValueError("primary_keys must not be empty")
    safe_pks = [validate_sql_identifier(pk, label="primary_key") for pk in primary_keys]
    join_clause = " AND ".join(f"target.{pk} = source.{pk}" for pk in safe_pks)
    return (
        f"MERGE INTO {target_fqn} AS target\n"  # nosec B608
        f"USING {source_view} AS source\n"
        f"ON {join_clause}\n"
        f"WHEN MATCHED AND target._record_hash <> source._record_hash THEN UPDATE SET *\n"
        f"WHEN NOT MATCHED THEN INSERT *"
    )


def _extract_merge_metrics(spark: Any, table_fqn: str) -> tuple[int | None, int, int]:
    """Read version, inserted, and updated row counts from DESCRIBE HISTORY LIMIT 1."""
    try:
        rows = spark.sql(f"DESCRIBE HISTORY {table_fqn} LIMIT 1").collect()
    except Exception:
        return None, 0, 0
    if not rows:
        return None, 0, 0
    row = rows[0]
    version_raw = row["version"] if isinstance(row, dict) else getattr(row, "version", None)
    metrics = (
        row["operationMetrics"] if isinstance(row, dict) else getattr(row, "operationMetrics", None)
    ) or {}
    inserted = int(metrics.get("numTargetRowsInserted", 0) or 0)
    updated = int(metrics.get("numTargetRowsUpdated", 0) or 0)
    version = int(version_raw) if version_raw is not None else None
    return version, inserted, updated


class SilverUpserter:
    """Execute Silver SQL transforms and upsert into Liquid-Clustered Delta tables."""

    def __init__(
        self,
        spark: Any,
        settings: PipelineSettings,
        *,
        sql_runner: SQLRunner | None = None,
        observability: ObservabilityContext | None = None,
    ) -> None:
        self._spark = spark
        self._settings = settings
        self._runner = sql_runner or SQLRunner(spark, settings)
        self._obs = observability
        self._logger = get_logger(__name__, run_id=settings.run_id)

    def _table_exists(self, target_fqn: str) -> bool:
        try:
            return bool(self._spark.catalog.tableExists(target_fqn))
        except Exception:
            return False

    def _commit_metadata(self, entity: str) -> str:
        return json.dumps(
            {
                "run_id": self._settings.run_id,
                "layer": "silver",
                "entity": entity,
            },
            sort_keys=True,
        )

    def _set_commit_metadata(self, entity: str | None) -> None:
        try:
            value = self._commit_metadata(entity) if entity else ""
            self._spark.conf.set("spark.databricks.delta.commitInfo.userMetadata", value)
        except Exception:
            self._logger.debug("Unable to set spark.databricks.delta.commitInfo.userMetadata")

    def upsert(self, spec: SilverTableSpec) -> SilverUpsertResult:
        """Transform a Silver entity via SQL and upsert idempotently into Delta."""
        safe_entity = validate_sql_identifier(spec.entity, label="entity")
        target_fqn = self._settings.fqn(self._settings.schema_silver, safe_entity)

        if self._obs is not None:
            with self._obs.track_step("silver", safe_entity) as tracker:
                result = self._run_upsert(spec, safe_entity, target_fqn)
                tracker.rows_in = result.rows_staged
                tracker.rows_out = result.rows_staged
                tracker.merge_inserted = result.merge_inserted
                tracker.merge_updated = result.merge_updated
                tracker.delta_version = result.delta_version
                return result

        return self._run_upsert(spec, safe_entity, target_fqn)

    def _run_upsert(
        self,
        spec: SilverTableSpec,
        entity: str,
        target_fqn: str,
    ) -> SilverUpsertResult:
        source_view = f"tmp_silver_{entity}"
        cluster_cols = ", ".join(
            validate_sql_identifier(col, label="cluster_by") for col in spec.cluster_by
        )
        interval = f"interval {self._settings.time_travel_retention_days} days"

        try:
            rendered = self._runner.load_and_render(spec.sql_file)
            statements = split_sql_statements(rendered)
            if len(statements) != 1:
                raise StorageError(
                    f"Silver SQL {spec.sql_file} must contain a single SELECT statement"
                )
            select_sql = statements[0]
            self._spark.sql(f"CREATE OR REPLACE TEMP VIEW {source_view} AS\n{select_sql}")
            staged_rows = int(self._spark.table(source_view).count())

            table_exists = self._table_exists(target_fqn)
            self._set_commit_metadata(entity)
            try:
                if not table_exists:
                    create_sql = (
                        f"CREATE TABLE IF NOT EXISTS {target_fqn}\n"  # noqa: S608 # nosec B608
                        f"USING DELTA\n"
                        f"CLUSTER BY ({cluster_cols})\n"
                        f"TBLPROPERTIES (\n"
                        f"  'delta.enableChangeDataFeed' = 'true',\n"
                        f"  'delta.logRetentionDuration' = '{interval}',\n"
                        f"  'delta.deletedFileRetentionDuration' = '{interval}'\n"
                        f")\n"
                        f"AS SELECT * FROM {source_view}"
                    )
                    self._spark.sql(create_sql)
                    version = extract_latest_delta_version(self._spark, target_fqn)
                    inserted, updated, created = staged_rows, 0, True
                else:
                    self._spark.sql(
                        build_silver_tblproperties_sql(
                            target_fqn, self._settings.time_travel_retention_days
                        )
                    )
                    merge_sql = build_merge_sql(target_fqn, source_view, spec.primary_keys)
                    self._spark.sql(merge_sql)
                    version, inserted, updated = _extract_merge_metrics(self._spark, target_fqn)
                    created = False
            finally:
                self._set_commit_metadata(None)
        except Exception as exc:
            raise StorageError(f"Failed Silver upsert for {entity}: {exc}") from exc

        self._logger.info(
            f"Silver upsert for {target_fqn}: staged={staged_rows}, "
            f"inserted={inserted}, updated={updated}, version={version}",
            extra={
                "entity": entity,
                "target_table": target_fqn,
                "rows_staged": staged_rows,
                "merge_inserted": inserted,
                "merge_updated": updated,
                "delta_version": version,
                "created_table": created,
            },
        )
        return SilverUpsertResult(
            entity=entity,
            target_table=target_fqn,
            rows_staged=staged_rows,
            merge_inserted=inserted,
            merge_updated=updated,
            delta_version=version,
            created_table=created,
        )
