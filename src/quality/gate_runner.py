"""Inter-task quality gate runner (Gates 1-5) for the Databricks Workflow DAG."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from src.config.settings import PipelineSettings
from src.core.exceptions import DataQualityError
from src.observability.ops_writer import OpsWriter
from src.quality.rules import DataQualityRule, NullRatioRule, RowCountRule, UniquenessRule
from src.quality.validator import DataQualityEngine, QualityAuditReport, build_gold_quality_rules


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
    ) -> None:
        self._spark = spark
        self._settings = settings
        self._engine = quality_engine or DataQualityEngine(spark, settings, ops_writer=ops_writer)
        self._landing_root = landing_root or Path(settings.landing_volume_path)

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
                export_reports=True,
                fail_fast=fail_fast,
            )
            reports.append(report)
        return reports

    def _run_landing_gate(
        self,
        *,
        entities: list[str] | None = None,
        fail_fast: bool = True,
    ) -> list[QualityAuditReport]:
        targets = entities or [
            "transparencia_convenios",
            "transparencia_emendas",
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
                "transparencia_convenios",
                "transparencia_emendas",
                "ibge_municipios",
                "ibge_populacao",
                "ibge_ipca",
                "bcb_ptax",
                "bcb_focus",
            ]
            return {
                self._settings.fqn(self._settings.schema_bronze, t): [RowCountRule(min_rows=1)]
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
