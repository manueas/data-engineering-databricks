"""Delta Lake lifecycle manager for Gold staging, WAP promotion, Time Travel, and CDF."""

from __future__ import annotations

import json
import shutil
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from src.bronze.ingestor import extract_latest_delta_version
from src.config.settings import PipelineSettings, validate_sql_identifier
from src.core.exceptions import StorageError
from src.core.logger import get_logger
from src.extractors.base import find_latest_valid_snapshot
from src.observability.telemetry import ObservabilityContext
from src.quality.rules import validate_table_fqn
from src.transformers.sql_runner import SQLRunner


@dataclass(frozen=True)
class GoldTableSpec:
    """Declarative specification for a Gold Star Schema or Data Mart table."""

    entity: str
    sql_file: str
    cluster_by: tuple[str, ...]


GOLD_TABLE_SPECS: tuple[GoldTableSpec, ...] = (
    GoldTableSpec("dim_tempo", "gold/01_dim_tempo.sql", ("ano", "mes")),
    GoldTableSpec(
        "dim_geografia",
        "gold/02_dim_geografia.sql",
        ("sigla_uf", "tipo_entidade_geografica"),
    ),
    GoldTableSpec("dim_orgao", "gold/03_dim_orgao.sql", ("codigo_orgao",)),
    GoldTableSpec("dim_macro_mensal", "gold/04_dim_macro_mensal.sql", ("ano_mes", "sigla_uf")),
    GoldTableSpec("fct_convenios", "gold/05_fct_convenios.sql", ("sigla_uf", "ano_mes")),
    GoldTableSpec("fct_emendas", "gold/06_fct_emendas.sql", ("ano", "sigla_uf")),
    GoldTableSpec(
        "mart_equidade_regional_uf",
        "gold/07_mart_equidade_regional_uf.sql",
        ("sigla_uf",),
    ),
    GoldTableSpec(
        "mart_gargalos_execucao_orgao",
        "gold/08_mart_gargalos_execucao_orgao.sql",
        ("codigo_orgao",),
    ),
    GoldTableSpec(
        "mart_convenios_vs_emendas_funcao",
        "gold/09_mart_convenios_vs_emendas_funcao.sql",
        ("ano", "sigla_uf"),
    ),
)

_SPEC_BY_ENTITY: dict[str, GoldTableSpec] = {spec.entity: spec for spec in GOLD_TABLE_SPECS}


class DeltaManager:
    """Manage Gold staging materialization, WAP promotion, maintenance, and Time Travel."""

    def __init__(self, spark: Any, settings: PipelineSettings) -> None:
        self._spark = spark
        self._settings = settings
        self._logger = get_logger(__name__, run_id=settings.run_id)

    def _tblproperties_clause(self) -> str:
        days = self._settings.time_travel_retention_days
        return (
            "TBLPROPERTIES ("
            "'delta.enableChangeDataFeed' = 'true', "
            f"'delta.logRetentionDuration' = 'interval {days} days', "
            f"'delta.deletedFileRetentionDuration' = 'interval {days} days'"
            ")"
        )

    def _set_commit_metadata(self, layer: str, entity: str) -> None:
        payload = json.dumps(
            {
                "run_id": self._settings.run_id,
                "layer": layer,
                "entity": entity,
                "load_mode": self._settings.load_mode,
            }
        )
        safe_payload = payload.replace("'", "''")
        try:
            self._spark.sql(
                f"SET spark.databricks.delta.commitInfo.userMetadata = '{safe_payload}'"
            )
        except Exception:
            self._logger.debug("Skipping SET userMetadata (restricted on Databricks Serverless)")

    def build_gold_staging(
        self,
        sql_runner: SQLRunner,
        *,
        observability: ObservabilityContext | None = None,
        entities: list[str] | None = None,
    ) -> dict[str, int | None]:
        """Materialize Gold SQL queries into `schema_gold_staging` for WAP auditing."""
        specs = self._select_specs(entities)
        versions: dict[str, int | None] = {}
        for spec in specs:
            target_fqn = validate_table_fqn(
                self._settings.fqn(self._settings.schema_gold_staging, spec.entity)
            )
            cluster_cols = ", ".join(
                validate_sql_identifier(c, label="cluster_col") for c in spec.cluster_by
            )
            query_sql = sql_runner.load_and_render(spec.sql_file).strip().rstrip(";")

            if observability is not None:
                with observability.track_step("gold_staging", spec.entity) as tracker:
                    version = self._materialize_ctas(
                        target_fqn, cluster_cols, query_sql, "gold_staging", spec.entity
                    )
                    tracker.delta_version = version
                    tracker.rows_out = self._safe_count(target_fqn) or 0
                    versions[spec.entity] = version
            else:
                versions[spec.entity] = self._materialize_ctas(
                    target_fqn, cluster_cols, query_sql, "gold_staging", spec.entity
                )
        return versions

    def promote_staging_to_gold(
        self,
        *,
        entities: list[str] | None = None,
        observability: ObservabilityContext | None = None,
    ) -> dict[str, int | None]:
        """Promote audited staging tables to Gold via CREATE OR REPLACE (keeps Time Travel)."""
        specs = self._select_specs(entities)
        versions: dict[str, int | None] = {}
        for spec in specs:
            staging_fqn = validate_table_fqn(
                self._settings.fqn(self._settings.schema_gold_staging, spec.entity)
            )
            gold_fqn = validate_table_fqn(
                self._settings.fqn(self._settings.schema_gold, spec.entity)
            )
            cluster_cols = ", ".join(
                validate_sql_identifier(c, label="cluster_col") for c in spec.cluster_by
            )
            select_sql = f"SELECT * FROM {staging_fqn}"  # noqa: S608 # nosec B608

            if observability is not None:
                with observability.track_step("gold", spec.entity) as tracker:
                    version = self._materialize_ctas(
                        gold_fqn, cluster_cols, select_sql, "gold", spec.entity
                    )
                    tracker.delta_version = version
                    tracker.rows_out = self._safe_count(gold_fqn) or 0
                    versions[spec.entity] = version
            else:
                versions[spec.entity] = self._materialize_ctas(
                    gold_fqn, cluster_cols, select_sql, "gold", spec.entity
                )
        return versions

    def _materialize_ctas(
        self,
        target_fqn: str,
        cluster_cols: str,
        select_sql: str,
        layer: str,
        entity: str,
    ) -> int | None:
        try:
            self._set_commit_metadata(layer, entity)
            ddl = (
                f"CREATE OR REPLACE TABLE {target_fqn} "  # noqa: S608 # nosec B608
                f"USING DELTA CLUSTER BY ({cluster_cols}) "
                f"{self._tblproperties_clause()} "
                f"AS {select_sql}"
            )
            self._spark.sql(ddl)
            return extract_latest_delta_version(self._spark, target_fqn)
        except Exception as exc:
            raise StorageError(f"Failed materializing {target_fqn}: {exc}") from exc

    def optimize_and_vacuum(
        self,
        table_fqns: list[str],
        *,
        retention_hours: int | None = None,
        ignore_missing: bool = False,
    ) -> None:
        """Run OPTIMIZE and VACUUM respecting the configured 30-day minimum retention."""
        retain = self._settings.retention_hours if retention_hours is None else retention_hours
        if retain < 168:
            raise ValueError(
                f"retention_hours must be >= 168 to protect Delta history, got {retain}"
            )
        for raw_fqn in table_fqns:
            safe_fqn = validate_table_fqn(raw_fqn)
            if ignore_missing and not self._spark.catalog.tableExists(safe_fqn):
                continue
            self._spark.sql(f"OPTIMIZE {safe_fqn}")
            self._spark.sql(f"VACUUM {safe_fqn} RETAIN {int(retain)} HOURS")

    def prune_landing_partitions(
        self,
        landing_root: Path | None = None,
        *,
        retention_days: int = 90,
        reference_date: date | None = None,
    ) -> list[str]:
        """Remove Landing date partitions older than retention_days, keeping latest snapshot."""
        if retention_days < 7:
            raise ValueError(f"retention_days must be >= 7, got {retention_days}")
        root = landing_root or Path(self._settings.landing_base_path())
        if not root.is_dir():
            return []

        ref_date = reference_date or self._settings.end_date
        cutoff = ref_date - timedelta(days=retention_days)
        removed: list[str] = []

        for entity_dir in sorted(p for p in root.iterdir() if p.is_dir()):
            latest_valid = find_latest_valid_snapshot(entity_dir)
            latest_resolved = latest_valid.resolve() if latest_valid is not None else None
            for part_dir in sorted(entity_dir.glob("ano=*/mes=*/dia=*")):
                if not part_dir.is_dir():
                    continue
                if latest_resolved is not None and part_dir.resolve() == latest_resolved:
                    continue
                try:
                    year = int(part_dir.parents[1].name.split("=", 1)[1])
                    month = int(part_dir.parent.name.split("=", 1)[1])
                    day = int(part_dir.name.split("=", 1)[1])
                    part_date = date(year, month, day)
                except (IndexError, ValueError):
                    continue
                if part_date < cutoff:
                    shutil.rmtree(part_dir)
                    removed.append(str(part_dir))
                    for parent in (part_dir.parent, part_dir.parents[1]):
                        if parent.is_dir() and not any(parent.iterdir()):
                            parent.rmdir()
        return removed

    def describe_history(self, table_fqn: str, *, limit: int = 20) -> list[dict[str, Any]]:
        """Return Delta commit history rows for Time Travel auditing."""
        safe_fqn = validate_table_fqn(table_fqn)
        rows = self._spark.sql(f"DESCRIBE HISTORY {safe_fqn} LIMIT {int(limit)}").collect()
        return [row.asDict() if hasattr(row, "asDict") else dict(row) for row in rows]

    def read_version_as_of(self, table_fqn: str, version: int) -> Any:
        """Read a historical snapshot of `table_fqn` at exact Delta `version`."""
        if version < 0:
            raise ValueError(f"Delta version must be >= 0, got {version}")
        safe_fqn = validate_table_fqn(table_fqn)
        return self._spark.sql(
            f"SELECT * FROM {safe_fqn} VERSION AS OF {int(version)}"  # noqa: S608 # nosec B608
        )

    def read_cdf_changes(
        self,
        table_fqn: str,
        starting_version: int,
        ending_version: int | None = None,
    ) -> Any:
        """Query Change Data Feed (`table_changes`) between Delta versions."""
        if starting_version < 0:
            raise ValueError(f"starting_version must be >= 0, got {starting_version}")
        safe_fqn = validate_table_fqn(table_fqn)
        if ending_version is not None:
            sql = (
                f"SELECT * FROM table_changes('{safe_fqn}', "  # noqa: S608 # nosec B608
                f"{int(starting_version)}, {int(ending_version)})"
            )
        else:
            sql = (
                f"SELECT * FROM table_changes('{safe_fqn}', "  # noqa: S608 # nosec B608
                f"{int(starting_version)})"
            )
        return self._spark.sql(sql)

    def _select_specs(self, entities: list[str] | None) -> tuple[GoldTableSpec, ...]:
        if entities is None:
            return GOLD_TABLE_SPECS
        unknown = [e for e in entities if e not in _SPEC_BY_ENTITY]
        if unknown:
            raise ValueError(f"Unknown Gold entities: {unknown}")
        return tuple(_SPEC_BY_ENTITY[e] for e in entities)

    def _safe_count(self, table_fqn: str) -> int | None:
        try:
            row = self._spark.sql(
                f"SELECT COUNT(*) AS cnt FROM {table_fqn}"  # noqa: S608 # nosec B608
            ).first()
            return int(row["cnt"]) if row else 0
        except Exception:
            return None
