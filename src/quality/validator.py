"""Data Quality Engine implementing WAP audit reports and Fail-Fast blocking."""

from __future__ import annotations

import csv
import json
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from src.config.settings import PipelineSettings
from src.core.exceptions import DataQualityError
from src.core.logger import get_logger
from src.observability.ops_writer import OpsWriter
from src.quality.rules import (
    DataQualityRule,
    DomainRule,
    NullRatioRule,
    QualityRuleResult,
    RangeRule,
    ReferentialIntegrityRule,
    RowCountRule,
    UniquenessRule,
)


@dataclass(frozen=True)
class QualityAuditReport:
    """Aggregated audit report for one table under a quality gate."""

    run_id: str
    gate_name: str
    table_fqn: str
    passed: bool
    total_rules: int
    passed_rules: int
    failed_errors: int
    warnings: int
    results: tuple[QualityRuleResult, ...]
    json_path: str | None = None
    csv_path: str | None = None


def build_gold_quality_rules(
    settings: PipelineSettings,
    schema: str,
) -> dict[str, list[DataQualityRule]]:
    """Build the full Data Quality rule suite for all 9 Gold tables."""
    dim_geo = settings.fqn(schema, "dim_geografia")
    dim_orgao = settings.fqn(schema, "dim_orgao")
    return {
        "dim_tempo": [
            RowCountRule(min_rows=365),
            UniquenessRule(("sk_tempo",)),
            NullRatioRule("data_calendario", max_null_ratio=0.0),
        ],
        "dim_geografia": [
            RowCountRule(min_rows=30),
            UniquenessRule(("sk_geografia",)),
            NullRatioRule("sigla_uf", max_null_ratio=0.0),
            DomainRule("tipo_entidade_geografica", ("MUNICIPIO", "UF_AGREGADA", "ESPECIAL")),
        ],
        "dim_orgao": [
            RowCountRule(min_rows=1),
            UniquenessRule(("sk_orgao",)),
            NullRatioRule("nome_orgao", max_null_ratio=0.0),
        ],
        "dim_macro_mensal": [
            RowCountRule(min_rows=1),
            UniquenessRule(("sk_macro_mensal",)),
            NullRatioRule("ano_mes", max_null_ratio=0.0),
            DomainRule("origem_ipca", ("REGIONAL_UF", "NACIONAL_FALLBACK", "INDISPONIVEL")),
        ],
        "fct_convenios": [
            RowCountRule(min_rows=1),
            UniquenessRule(("id_convenio",)),
            RangeRule("valor_global_brl", min_value=0.0),
            RangeRule("valor_liberado_brl", min_value=0.0),
            ReferentialIntegrityRule("sk_geografia", dim_geo, "sk_geografia"),
            ReferentialIntegrityRule("sk_orgao", dim_orgao, "sk_orgao"),
        ],
        "fct_emendas": [
            RowCountRule(min_rows=1),
            UniquenessRule(("codigo_emenda",)),
            RangeRule("valor_empenhado_brl", min_value=0.0),
            RangeRule("valor_pago_brl", min_value=0.0),
            ReferentialIntegrityRule("sk_geografia", dim_geo, "sk_geografia"),
        ],
        "mart_equidade_regional_uf": [
            RowCountRule(min_rows=1),
            UniquenessRule(("sigla_uf",)),
            RangeRule("investimento_total_brl", min_value=0.0),
        ],
        "mart_gargalos_execucao_orgao": [
            RowCountRule(min_rows=1),
            UniquenessRule(("codigo_orgao",)),
            RangeRule("valor_global_total_brl", min_value=0.0),
        ],
        "mart_convenios_vs_emendas_funcao": [
            RowCountRule(min_rows=1),
            UniquenessRule(("sigla_uf", "ano", "tema_funcao")),
            RangeRule("total_empenhado_emendas_brl", min_value=0.0),
        ],
    }


GOLD_QUALITY_RULES = build_gold_quality_rules


class DataQualityEngine:
    """Execute rules, persist audit artifacts (JSON/CSV + ops), and enforce WAP fail-fast."""

    def __init__(
        self,
        spark: Any,
        settings: PipelineSettings,
        ops_writer: OpsWriter | None = None,
        report_dir: Path | None = None,
    ) -> None:
        self._spark = spark
        self._settings = settings
        self._ops_writer = ops_writer
        self._report_dir = report_dir or Path(f"/Volumes/{settings.catalog}/gold/reports")
        self._logger = get_logger(__name__, run_id=settings.run_id)

    def validate_table(
        self,
        table_fqn: str,
        rules: list[DataQualityRule],
        *,
        gate_name: str = "gold_wap",
        export_reports: bool = True,
        fail_fast: bool = True,
    ) -> QualityAuditReport:
        """Run all rules on `table_fqn`, export reports before raising on errors."""
        results = tuple(rule.evaluate(self._spark, table_fqn) for rule in rules)
        failed_errors = sum(1 for r in results if not r.passed and r.severity == "ERROR")
        warnings = sum(1 for r in results if not r.passed and r.severity == "WARNING")
        passed_rules = sum(1 for r in results if r.passed)
        passed = failed_errors == 0

        json_path: str | None = None
        csv_path: str | None = None
        if export_reports:
            json_path, csv_path = self._export_reports(gate_name, table_fqn, results)

        self._persist_ops_history(gate_name, table_fqn, results)

        report = QualityAuditReport(
            run_id=self._settings.run_id,
            gate_name=gate_name,
            table_fqn=table_fqn,
            passed=passed,
            total_rules=len(results),
            passed_rules=passed_rules,
            failed_errors=failed_errors,
            warnings=warnings,
            results=results,
            json_path=json_path,
            csv_path=csv_path,
        )

        if not passed and fail_fast:
            failed_names = ", ".join(
                r.rule_name for r in results if not r.passed and r.severity == "ERROR"
            )
            raise DataQualityError(
                f"Gate '{gate_name}' failed for {table_fqn}: "
                f"{failed_errors} error(s) [{failed_names}]"
            )
        return report

    def _export_reports(
        self,
        gate_name: str,
        table_fqn: str,
        results: tuple[QualityRuleResult, ...],
    ) -> tuple[str | None, str | None]:
        """Write JSON and CSV audit evidence before any fail-fast exception."""
        try:
            self._report_dir.mkdir(parents=True, exist_ok=True)
            safe_table = table_fqn.replace(".", "_")
            stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
            stem = f"{gate_name}_{safe_table}_{self._settings.run_id}_{stamp}"
            json_file = self._report_dir / f"{stem}.json"
            csv_file = self._report_dir / f"{stem}.csv"

            payload = {
                "run_id": self._settings.run_id,
                "gate_name": gate_name,
                "table_fqn": table_fqn,
                "generated_at_utc": datetime.now(UTC).isoformat(),
                "results": [asdict(r) for r in results],
            }
            json_file.write_text(json.dumps(payload, indent=2), encoding="utf-8")

            with csv_file.open("w", newline="", encoding="utf-8") as handle:
                writer = csv.DictWriter(
                    handle,
                    fieldnames=[
                        "rule_name",
                        "table_fqn",
                        "passed",
                        "severity",
                        "records_checked",
                        "failed_records",
                        "details",
                        "metric_value",
                    ],
                )
                writer.writeheader()
                for item in results:
                    writer.writerow(asdict(item))
            return str(json_file), str(csv_file)
        except OSError as exc:
            self._logger.warning("Could not write DQ report files to %s: %s", self._report_dir, exc)
            return None, None

    def _persist_ops_history(
        self,
        gate_name: str,
        table_fqn: str,
        results: tuple[QualityRuleResult, ...],
    ) -> None:
        if self._ops_writer is None:
            return
        records = [
            {
                "run_id": self._settings.run_id,
                "gate_name": gate_name,
                "table_fqn": table_fqn,
                "rule_name": r.rule_name,
                "passed": r.passed,
                "severity": r.severity,
                "records_checked": r.records_checked,
                "failed_records": r.failed_records,
                "details": r.details,
                "checked_at_utc": datetime.now(UTC).isoformat(),
            }
            for r in results
        ]
        self._ops_writer.write_data_quality_history(records)
