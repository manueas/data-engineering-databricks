"""Pipeline runtime settings combining JSON defaults, Databricks widgets, and Secrets."""

from __future__ import annotations

import re
import uuid
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from src.config.api_config_loader import APISourceConfig, load_api_configs
from src.core.exceptions import ConfigValidationError, SQLIdentifierError
from src.core.logger import set_run_id

_SQL_IDENTIFIER_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]{0,62}$")
_VALID_LOAD_MODES = frozenset({"incremental", "full"})
_BRT_TZ = ZoneInfo("America/Sao_Paulo")


def validate_sql_identifier(identifier: str, *, label: str = "identifier") -> str:
    """Validate a Unity Catalog identifier against SQL injection patterns."""
    cleaned = (identifier or "").strip()
    if not _SQL_IDENTIFIER_RE.match(cleaned):
        raise SQLIdentifierError(
            f"Invalid SQL {label}: {identifier!r}. Expected pattern ^[a-zA-Z_][a-zA-Z0-9_]{{0,62}}$"
        )
    return cleaned


def resolve_date_window(
    start_date: str,
    end_date: str,
    *,
    reference_date: date | None = None,
) -> tuple[date, date]:
    """Resolve 'AUTO' (D-30..D-1) or explicit DD/MM/YYYY dates into validated date bounds."""
    today = reference_date or datetime.now(_BRT_TZ).date()
    start_raw = (start_date or "AUTO").strip()
    end_raw = (end_date or "AUTO").strip()

    try:
        resolved_end = (
            today - timedelta(days=1)
            if end_raw.upper() == "AUTO"
            else datetime.strptime(end_raw, "%d/%m/%Y").date()
        )
        resolved_start = (
            today - timedelta(days=30)
            if start_raw.upper() == "AUTO"
            else datetime.strptime(start_raw, "%d/%m/%Y").date()
        )
    except ValueError as exc:
        raise ConfigValidationError(
            f"Invalid date format ({start_raw!r}..{end_raw!r}); expected AUTO or DD/MM/YYYY"
        ) from exc

    if resolved_start > resolved_end:
        raise ConfigValidationError(
            f"start_date ({resolved_start}) cannot be after end_date ({resolved_end})"
        )
    return resolved_start, resolved_end


def _read_widget(dbutils: Any, name: str, default: str) -> str:
    """Read a Databricks widget value safely, returning default when unavailable."""
    if dbutils is None:
        return default
    try:
        value = dbutils.widgets.get(name)
    except Exception:
        return default
    cleaned = str(value).strip() if value is not None else ""
    return cleaned or default


@dataclass(frozen=True)
class PipelineSettings:
    """Immutable runtime settings merged from JSON configs, Widgets, and Secrets."""

    catalog: str
    start_date: date
    end_date: date
    load_mode: str
    entities: tuple[str, ...]
    run_id: str
    api_configs: dict[str, APISourceConfig]
    max_pages_override: int | None = None
    schema_landing: str = "landing"
    schema_bronze: str = "bronze"
    schema_silver: str = "silver"
    schema_gold: str = "gold"
    schema_gold_staging: str = "gold_staging"
    schema_ops: str = "ops"
    schema_prefix: str = ""
    landing_volume: str = "raw_apis"
    time_travel_retention_days: int = 30

    def __post_init__(self) -> None:
        if self.time_travel_retention_days < 7:
            raise ConfigValidationError(
                "time_travel_retention_days must be >= 7 (Delta Lake minimum safe retention)"
            )

    @property
    def retention_hours(self) -> int:
        """Return Delta VACUUM retention threshold in hours."""
        return self.time_travel_retention_days * 24

    @property
    def start_date_br(self) -> str:
        """Return start_date formatted as DD/MM/YYYY for CGU and BCB APIs."""
        return self.start_date.strftime("%d/%m/%Y")

    @property
    def end_date_br(self) -> str:
        """Return end_date formatted as DD/MM/YYYY for CGU and BCB APIs."""
        return self.end_date.strftime("%d/%m/%Y")

    def fqn(self, schema: str, table: str) -> str:
        """Return a validated 3-level Unity Catalog table name (<catalog>.<schema>.<table>)."""
        safe_schema = validate_sql_identifier(schema, label="schema")
        safe_table = validate_sql_identifier(table, label="table")
        return f"{self.catalog}.{safe_schema}.{safe_table}"

    def landing_base_path(self) -> str:
        """Return the base Unity Catalog Volume path for raw API landings."""
        return f"/Volumes/{self.catalog}/{self.schema_landing}/{self.landing_volume}"

    def landing_entity_path(self, entity: str, extraction_date: date | None = None) -> str:
        """Return the partitioned Landing path: .../raw_apis/<entity>/ano=YYYY/mes=MM/dia=DD."""
        safe_entity = validate_sql_identifier(entity, label="entity")
        ref = extraction_date or self.end_date
        return (
            f"{self.landing_base_path()}/{safe_entity}"
            f"/ano={ref.year:04d}/mes={ref.month:02d}/dia={ref.day:02d}"
        )

    @classmethod
    def from_runtime(
        cls,
        *,
        config_dir: Path | str = Path("config/apis"),
        dbutils: Any = None,
        overrides: dict[str, str] | None = None,
        reference_date: date | None = None,
        env_fallback: bool = True,
    ) -> PipelineSettings:
        """Build validated PipelineSettings from JSON configs, Widgets, and Secrets."""
        ovr = overrides or {}
        catalog = validate_sql_identifier(
            ovr.get("catalog") or _read_widget(dbutils, "catalog", "gov_br_lakehouse"),
            label="catalog",
        )
        raw_prefix = ovr.get("schema_prefix")
        if raw_prefix is None:
            raw_prefix = _read_widget(dbutils, "schema_prefix", "")
        prefix = raw_prefix.strip()
        schema_names = {
            base: validate_sql_identifier(f"{prefix}{base}", label=f"schema_{base}")
            for base in ("landing", "bronze", "silver", "gold", "gold_staging", "ops")
        }
        raw_load_mode = ovr.get("load_mode") or _read_widget(dbutils, "load_mode", "incremental")
        load_mode = raw_load_mode.lower()
        if load_mode not in _VALID_LOAD_MODES:
            raise ConfigValidationError(f"Invalid load_mode: {load_mode!r}")

        raw_start = ovr.get("start_date") or _read_widget(dbutils, "start_date", "AUTO")
        raw_end = ovr.get("end_date") or _read_widget(dbutils, "end_date", "AUTO")
        start_dt, end_dt = resolve_date_window(raw_start, raw_end, reference_date=reference_date)

        raw_max_pages = ovr.get("max_pages_override") or _read_widget(
            dbutils, "max_pages_override", ""
        )
        max_pages_override: int | None = None
        if raw_max_pages:
            try:
                max_pages_override = int(raw_max_pages)
            except ValueError as exc:
                raise ConfigValidationError(
                    f"Invalid max_pages_override: {raw_max_pages!r}"
                ) from exc
            if max_pages_override < 1:
                raise ConfigValidationError("max_pages_override must be >= 1")

        run_id = ovr.get("run_id") or _read_widget(dbutils, "run_id", "") or str(uuid.uuid4())
        set_run_id(run_id)

        api_configs = load_api_configs(
            config_dir,
            max_pages_override=max_pages_override,
            dbutils=dbutils,
            env_fallback=env_fallback,
        )

        raw_entities = ovr.get("entities") or _read_widget(dbutils, "entities", "all")
        if raw_entities.lower() == "all":
            selected = tuple(api_configs.keys())
        else:
            requested = tuple(e.strip() for e in raw_entities.split(",") if e.strip())
            unknown = [e for e in requested if e not in api_configs]
            if not requested or unknown:
                bad = unknown or raw_entities
                raise ConfigValidationError(f"Unknown entities requested: {bad}")
            selected = requested

        raw_retention = ovr.get("time_travel_retention_days") or _read_widget(
            dbutils, "time_travel_retention_days", "30"
        )
        try:
            retention_days = int(raw_retention)
        except ValueError as exc:
            raise ConfigValidationError(
                f"Invalid time_travel_retention_days: {raw_retention!r}"
            ) from exc

        return cls(
            catalog=catalog,
            start_date=start_dt,
            end_date=end_dt,
            load_mode=load_mode,
            entities=selected,
            run_id=run_id,
            api_configs=api_configs,
            max_pages_override=max_pages_override,
            schema_landing=schema_names["landing"],
            schema_bronze=schema_names["bronze"],
            schema_silver=schema_names["silver"],
            schema_gold=schema_names["gold"],
            schema_gold_staging=schema_names["gold_staging"],
            schema_ops=schema_names["ops"],
            schema_prefix=prefix,
            time_travel_retention_days=retention_days,
        )
