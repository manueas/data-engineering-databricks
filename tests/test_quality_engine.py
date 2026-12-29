"""Unit tests for Data Quality rules, WAP engine, ops history persistence, and GateRunner."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock

import pytest
from src.config.settings import PipelineSettings
from src.core.exceptions import DataQualityError
from src.quality.gate_runner import GateRunner
from src.quality.rules import (
    DomainRule,
    NullRatioRule,
    RangeRule,
    ReferentialIntegrityRule,
    RowCountRule,
    SchemaRule,
    UniquenessRule,
    validate_table_fqn,
)
from src.quality.validator import DataQualityEngine, build_gold_quality_rules


def _make_settings() -> PipelineSettings:
    return PipelineSettings.from_runtime(
        config_dir="config/apis",
        overrides={
            "catalog": "workspace",
            "start_date": "01/01/2026",
            "end_date": "10/01/2026",
            "load_mode": "incremental",
            "run_id": "run-dq-01",
        },
        env_fallback=False,
    )


def _spark_returning(
    row: dict[str, object] | None = None,
    columns: list[str] | None = None,
) -> MagicMock:
    spark = MagicMock()
    df = MagicMock()
    df.first.return_value = row
    df.columns = columns or []
    spark.sql.return_value = df
    spark.table.return_value = df
    return spark


def test_validate_table_fqn_rejects_invalid() -> None:
    assert validate_table_fqn("workspace.gold.fct_convenios") == "workspace.gold.fct_convenios"
    with pytest.raises(ValueError, match="3-part"):
        validate_table_fqn("gold.fct_convenios")


def test_rules_pass_and_fail_cases() -> None:
    assert RowCountRule(min_rows=5).evaluate(_spark_returning({"cnt": 10}), "w.g.t").passed is True
    assert RowCountRule(min_rows=5).evaluate(_spark_returning({"cnt": 2}), "w.g.t").passed is False

    schema_rule = SchemaRule(("id", "valor"))
    res_schema_ok = schema_rule.evaluate(
        _spark_returning(columns=["id", "valor", "extra"]), "w.g.t"
    )
    assert res_schema_ok.passed is True
    res_schema_fail = schema_rule.evaluate(_spark_returning(columns=["id"]), "w.g.t")
    assert res_schema_fail.passed is False
    assert "valor" in res_schema_fail.details

    null_rule = NullRatioRule("sigla_uf", max_null_ratio=0.1)
    assert (
        null_rule.evaluate(_spark_returning({"total_cnt": 100, "null_cnt": 5}), "w.g.t").passed
        is True
    )
    assert (
        null_rule.evaluate(_spark_returning({"total_cnt": 100, "null_cnt": 25}), "w.g.t").passed
        is False
    )

    uniq_rule = UniquenessRule(("id_convenio",))
    assert uniq_rule.evaluate(_spark_returning({"dup_groups": 0}), "w.g.t").passed is True
    assert uniq_rule.evaluate(_spark_returning({"dup_groups": 3}), "w.g.t").passed is False

    range_rule = RangeRule("valor", min_value=0.0, max_value=100.0)
    assert (
        range_rule.evaluate(_spark_returning({"total_cnt": 10, "bad_cnt": 0}), "w.g.t").passed
        is True
    )
    assert (
        range_rule.evaluate(_spark_returning({"total_cnt": 10, "bad_cnt": 2}), "w.g.t").passed
        is False
    )

    dom_rule = DomainRule("origem_ipca", ("REGIONAL_UF", "NACIONAL_FALLBACK"))
    assert (
        dom_rule.evaluate(_spark_returning({"total_cnt": 10, "bad_cnt": 0}), "w.g.t").passed is True
    )
    assert (
        dom_rule.evaluate(_spark_returning({"total_cnt": 10, "bad_cnt": 1}), "w.g.t").passed
        is False
    )

    fk_rule = ReferentialIntegrityRule("sk_orgao", "w.g.dim_orgao", "sk_orgao")
    assert fk_rule.evaluate(_spark_returning({"orphan_cnt": 0}), "w.g.fct_convenios").passed is True
    fk_fail = fk_rule.evaluate(_spark_returning({"orphan_cnt": 4}), "w.g.fct_convenios")
    assert fk_fail.passed is False
    assert fk_fail.failed_records == 4


def test_quality_engine_persists_ops_history_before_fail_fast() -> None:
    settings = _make_settings()
    spark = _spark_returning({"cnt": 0})
    ops_writer = MagicMock()
    engine = DataQualityEngine(spark, settings, ops_writer=ops_writer)

    with pytest.raises(DataQualityError, match="gold_wap"):
        engine.validate_table(
            "workspace.gold_staging.fct_convenios",
            [RowCountRule(min_rows=1)],
            gate_name="gold_wap",
        )

    ops_writer.write_data_quality_history.assert_called_once()
    records = ops_writer.write_data_quality_history.call_args.args[0]
    assert len(records) == 1
    assert records[0]["gate_name"] == "gold_wap"
    assert records[0]["table_fqn"] == "workspace.gold_staging.fct_convenios"
    assert records[0]["passed"] is False


def test_quality_engine_allows_warnings_without_raising() -> None:
    settings = _make_settings()
    spark = _spark_returning({"total_cnt": 10, "null_cnt": 5})
    engine = DataQualityEngine(spark, settings)

    report = engine.validate_table(
        "workspace.gold_staging.dim_orgao",
        [NullRatioRule("nome_orgao", max_null_ratio=0.0, severity="WARNING")],
    )
    assert report.passed is True
    assert report.warnings == 1
    assert report.failed_errors == 0


def test_build_gold_quality_rules_covers_all_nine_tables() -> None:
    settings = _make_settings()
    rules = build_gold_quality_rules(settings, settings.schema_gold_staging)
    assert len(rules) == 9
    assert "fct_convenios" in rules
    assert any(isinstance(r, ReferentialIntegrityRule) for r in rules["fct_convenios"])
    assert any(isinstance(r, ReferentialIntegrityRule) for r in rules["fct_emendas"])


def test_gate_runner_landing_and_table_gates(tmp_path: Path) -> None:
    settings = _make_settings()
    landing_dir = tmp_path / "landing"
    (landing_dir / "bcb_ptax").mkdir(parents=True)
    (landing_dir / "bcb_ptax" / "data.json").write_text('[{"data":"01/01/2026"}]', encoding="utf-8")

    spark = MagicMock()
    spark.table.side_effect = lambda fqn: MagicMock(
        columns=(
            ["data", "valor", "_ingested_at_utc", "_run_id", "_extraction_date"]
            if "bronze" in fqn
            else ["ano_mes", "_record_hash"]
        )
    )
    spark.catalog.tableExists.return_value = False
    spark.sql.side_effect = lambda sql: MagicMock(
        first=MagicMock(
            return_value={
                "cnt": 1000,
                "dup_groups": 0,
                "total_cnt": 1000,
                "null_cnt": 0,
                "bad_cnt": 0,
                "orphan_cnt": 0,
            }
        )
    )
    ops_writer = MagicMock()
    engine = DataQualityEngine(spark, settings, ops_writer=ops_writer)
    default_runner = GateRunner(spark, settings, quality_engine=engine)
    assert default_runner._landing_root == Path(settings.landing_base_path())
    runner = GateRunner(
        spark, settings, quality_engine=engine, ops_writer=ops_writer, landing_root=landing_dir
    )

    landing_reports = runner.run_gate("post_landing", entities=["bcb_ptax"])
    assert landing_reports[0].passed is True

    with pytest.raises(DataQualityError, match="post_landing"):
        runner.run_gate("post_landing", entities=["ibge_ipca"])

    assert len(runner.run_gate("post_bronze", entities=["bcb_ptax"])) == 1
    assert len(runner.run_gate("post_silver", entities=["bcb_dolar_mensal"])) == 1
    assert len(runner.run_gate("gold_wap", entities=["dim_orgao"])) == 1
    assert len(runner.run_gate("post_gold_smoke", entities=["dim_orgao"])) == 1

    with pytest.raises(ValueError, match="Unsupported gate_name"):
        runner.run_gate("unknown_gate")


def test_gate_runner_volume_anomaly_records_warning_and_blocks_zero_rows() -> None:
    settings = _make_settings()
    spark = MagicMock()
    spark.table.return_value = MagicMock(columns=["ano_mes", "_record_hash"])
    spark.catalog.tableExists.return_value = True

    def _sql_side_effect(query: str) -> MagicMock:
        df = MagicMock()
        if "layer_step_metrics" in query:
            df.collect.return_value = [{"rows_out": 1000}, {"rows_out": 1000}]
        else:
            df.first.return_value = {
                "cnt": 100,
                "dup_groups": 0,
                "total_cnt": 100,
                "null_cnt": 0,
                "bad_cnt": 0,
                "orphan_cnt": 0,
            }
        return df

    spark.sql.side_effect = _sql_side_effect
    ops_writer = MagicMock()
    engine = DataQualityEngine(spark, settings, ops_writer=ops_writer)
    runner = GateRunner(spark, settings, quality_engine=engine, ops_writer=ops_writer)

    reports = runner.run_gate("post_silver", entities=["bcb_dolar_mensal"])
    assert len(reports) == 1
    anomaly_calls = [
        c.args[0][0]
        for c in ops_writer.write_data_quality_history.call_args_list
        if c.args[0][0]["rule_name"] == "volume_anomaly"
    ]
    assert len(anomaly_calls) == 1
    assert anomaly_calls[0]["passed"] is False
    assert anomaly_calls[0]["severity"] == "WARNING"
