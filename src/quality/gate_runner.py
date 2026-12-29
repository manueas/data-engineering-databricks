"""Inter-task quality gate runner (Gates 1-5) for the Databricks Workflow DAG."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from src.config.settings import PipelineSettings
from src.core.exceptions import DataQualityError
from src.observability.anomaly import VolumeAnomalyDetector
from src.observability.ops_writer import OpsWriter
from src.quality.rules import (
    DataQualityRule,
    NullRatioRule,
    RowCountRule,
    SchemaRule,
    UniquenessRule,
)
from src.quality.validator import DataQualityEngine, QualityAuditReport, build_gold_quality_rules

_BRONZE_MIN_COLUMNS: dict[str, tuple[str, ...]] = {
    "convenios": (
        "id",
        "dimConvenio",
        "orgao",
        "municipioConvenente",
        "_ingested_at_utc",
        "_run_id",
        "_extraction_date",
    ),
    "emendas": (
        "codigoEmenda",
        "ano",
        "valorEmpenhado",
        "valorPago",
        "_ingested_at_utc",
        "_run_id",
        "_extraction_date",
    ),
    "ibge_municipios": ("id", "nome", "_ingested_at_utc", "_run_id", "_extraction_date"),
    "ibge_populacao": ("resultados", "_ingested_at_utc", "_run_id", "_extraction_date"),
    "ibge_ipca": ("resultados", "_ingested_at_utc", "_run_id", "_extraction_date"),
    "bcb_ptax": ("data", "valor", "_ingested_at_utc", "_run_id", "_extraction_date"),
    "bcb_focus": (
        "Indicador",
        "Data",
        "DataReferencia",
        "Mediana",
        "_ingested_at_utc",
        "_run_id",
        "_extraction_date",
    ),
}


class GateRunner:
    """Coordinate Gates 1-5 across Landing, Bronze, Silver, Gold WAP, and Smoke."""

    def __init__(
        self,
        spark: Any,
        settings: PipelineSettings,
        *,
        quality_engine: DataQualityEngine | None = None,
        ops_writer: OpsWriter | None = None,
        landing_root: Path | None = None,
        anomaly_detector: VolumeAnomalyDetector | None = None,
    ) -> None:
        self._spark = spark
        self._settings = settings
        self._ops_writer = ops_writer
        self._engine = quality_engine or DataQualityEngine(spark, settings, ops_writer=ops_writer)
        self._landing_root = landing_root or Path(settings.landing_base_path())
        self._anomaly_detector = anomaly_detector or VolumeAnomalyDetector()

    def run_gate(
        self,
        gate_name: str,
        *,
        entities: list[str] | None = None,
        fail_fast: bool = True,
    ) -> list[QualityAuditReport]:
        """Execute all checks registered for `gate_name`."""
        if gate_name == "post_landing":
            return self._run_landing_gate(entities=entities, fail_fast=fail_fast)

        rule_map = self._resolve_table_rules(gate_name, entities=entities)
        reports: list[QualityAuditReport] = []
        for table_fqn, rules in rule_map.items():
            report = self._engine.validate_table(
                table_fqn,
                rules,
                gate_name=gate_name,
                fail_fast=fail_fast,
            )
            reports.append(report)
            self._evaluate_volume_anomaly(gate_name, table_fqn, report, fail_fast=fail_fast)
        return reports

    def _evaluate_volume_anomaly(
        self,
        gate_name: str,
        table_fqn: str,
        report: QualityAuditReport,
        *,
        fail_fast: bool,
    ) -> None:
        if gate_name not in {"post_bronze", "post_silver", "gold_wap"}:
            return
        row_rule = next(
            (r for r in report.results if r.rule_name.startswith("row_count_gte_")),
            None,
        )
        if row_rule is None:
            return
        layer = gate_name.removeprefix("post_")
        entity = table_fqn.split(".")[-1]
        history = self._fetch_historical_row_counts(layer, entity)
        anomaly = self._anomaly_detector.evaluate(
            layer=layer,
            entity=entity,
            current_rows=int(row_rule.metric_value),
            historical_rows=history,
        )
        if self._ops_writer is not None:
            self._ops_writer.write_data_quality_history(
                [
                    {
                        "run_id": self._settings.run_id,
                        "gate_name": gate_name,
                        "table_fqn": table_fqn,
                        "rule_name": "volume_anomaly",
                        "passed": not anomaly.is_anomaly,
                        "severity": "ERROR" if anomaly.severity == "CRITICAL" else "WARNING",
                        "records_checked": anomaly.current_rows,
                        "failed_records": 1 if anomaly.is_anomaly else 0,
                        "details": anomaly.message,
                        "checked_at_utc": datetime.now(UTC).isoformat(),
                    }
                ]
            )
        if fail_fast and anomaly.severity == "CRITICAL":
            raise DataQualityError(f"Gate '{gate_name}' failed volume anomaly: {anomaly.message}")

    def _fetch_historical_row_counts(self, layer: str, entity: str) -> list[int]:
        metrics_fqn = self._settings.fqn(self._settings.schema_ops, "layer_step_metrics")
        try:
            if not self._spark.catalog.tableExists(metrics_fqn):
                return []
            rows = self._spark.sql(
                f"SELECT rows_out FROM {metrics_fqn} "  # noqa: S608 # nosec B608
                f"WHERE layer = '{layer}' AND entity = '{entity}' "
                f"AND run_id <> '{self._settings.run_id}' AND status = 'SUCCESS' "
                "ORDER BY recorded_at_utc DESC LIMIT 7"
            ).collect()
            values = [int(r["rows_out"]) for r in reversed(rows) if r["rows_out"] is not None]
            return values
        except Exception:
            return []

    def _run_landing_gate(
        self,
        *,
        entities: list[str] | None = None,
        fail_fast: bool = True,
    ) -> list[QualityAuditReport]:
        targets = entities or [
            "convenios",
            "emendas",
            "ibge_municipios",
            "ibge_populacao",
            "ibge_ipca",
            "bcb_ptax",
            "bcb_focus",
        ]
        missing: list[str] = []
        for entity in targets:
            entity_dir = self._landing_root / entity
            json_files = list(entity_dir.rglob("*.json")) if entity_dir.exists() else []
            non_empty = [f for f in json_files if f.stat().st_size > 0]
            if not non_empty:
                missing.append(entity)

        if missing and fail_fast:
            raise DataQualityError(
                f"Gate 'post_landing' failed: missing non-empty JSON payloads for {missing}"
            )
        return [
            QualityAuditReport(
                run_id=self._settings.run_id,
                gate_name="post_landing",
                table_fqn=str(self._landing_root),
                passed=len(missing) == 0,
                total_rules=len(targets),
                passed_rules=len(targets) - len(missing),
                failed_errors=len(missing),
                warnings=0,
                results=(),
            )
        ]

    def _resolve_table_rules(
        self,
        gate_name: str,
        *,
        entities: list[str] | None = None,
    ) -> dict[str, list[DataQualityRule]]:
        if gate_name == "post_bronze":
            tables = entities or [
                "convenios",
                "emendas",
                "ibge_municipios",
                "ibge_populacao",
                "ibge_ipca",
                "bcb_ptax",
                "bcb_focus",
            ]
            return {
                self._settings.fqn(self._settings.schema_bronze, t): [
                    RowCountRule(min_rows=1),
                    *([SchemaRule(_BRONZE_MIN_COLUMNS[t])] if t in _BRONZE_MIN_COLUMNS else []),
                ]
                for t in tables
            }

        if gate_name == "post_silver":
            silver_keys: dict[str, tuple[str, ...]] = {
                "convenios": ("id_convenio",),
                "emendas": ("codigo_emenda",),
                "ibge_localidades_pop": ("codigo_municipio_ibge",),
                "ibge_ipca_regional": ("ano_mes", "codigo_localidade_ibge"),
                "bcb_dolar_mensal": ("ano_mes",),
                "bcb_focus_mensal": ("indicador", "data_referencia", "data_pesquisa"),
            }
            selected = entities or list(silver_keys)
            return {
                self._settings.fqn(self._settings.schema_silver, t): [
                    SchemaRule((*silver_keys[t], "_record_hash")),
                    RowCountRule(min_rows=1),
                    UniquenessRule(silver_keys[t]),
                    NullRatioRule(silver_keys[t][0], max_null_ratio=0.0),
                ]
                for t in selected
            }

        if gate_name == "gold_wap":
            gold_rules = build_gold_quality_rules(
                self._settings, self._settings.schema_gold_staging
            )
            selected = entities or list(gold_rules)
            return {
                self._settings.fqn(self._settings.schema_gold_staging, t): gold_rules[t]
                for t in selected
            }

        if gate_name == "post_gold_smoke":
            gold_tables = entities or list(
                build_gold_quality_rules(self._settings, self._settings.schema_gold)
            )
            return {
                self._settings.fqn(self._settings.schema_gold, t): [RowCountRule(min_rows=1)]
                for t in gold_tables
            }

        raise ValueError(f"Unsupported gate_name '{gate_name}'")
