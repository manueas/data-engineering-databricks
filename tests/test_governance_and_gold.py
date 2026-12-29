"""Unit tests for Gold SQL contracts, DeltaManager (WAP/Time Travel/CDF), and CatalogCommenter."""

from __future__ import annotations

import json
import re
from datetime import date
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from src.config.settings import PipelineSettings
from src.governance.catalog_comments import GOLD_CATALOG_COMMENTS, CatalogCommenter
from src.governance.delta_manager import GOLD_TABLE_SPECS, DeltaManager
from src.observability.telemetry import ObservabilityContext
from src.transformers.sql_runner import SQLRunner


def _make_settings() -> PipelineSettings:
    return PipelineSettings.from_runtime(
        config_dir="config/apis",
        overrides={
            "catalog": "workspace",
            "start_date": "01/01/2026",
            "end_date": "10/01/2026",
            "load_mode": "incremental",
            "run_id": "run-gov-01",
            "time_travel_retention_days": "30",
        },
        env_fallback=False,
    )


def test_all_nine_gold_sqls_render_cleanly() -> None:
    settings = _make_settings()
    runner = SQLRunner(MagicMock(), settings, sql_root=Path("sql"))
    assert len(GOLD_TABLE_SPECS) == 9

    for spec in GOLD_TABLE_SPECS:
        rendered = runner.load_and_render(spec.sql_file)
        assert "${" not in rendered, f"Legacy placeholder in {spec.sql_file}"
        assert ":catalog" not in rendered, f"Unresolved :catalog in {spec.sql_file}"
        assert ":schema_" not in rendered, f"Unresolved :schema_* in {spec.sql_file}"
        assert re.search(r"\bSELECT\b", rendered, re.IGNORECASE)


def test_delta_manager_staging_and_wap_promotion_preserves_time_travel() -> None:
    settings = _make_settings()
    executed_sqls: list[str] = []
    spark = MagicMock()

    def _sql(query: str) -> MagicMock:
        executed_sqls.append(query)
        df = MagicMock()
        if query.startswith("DESCRIBE HISTORY"):
            df.collect.return_value = [{"version": 4, "operation": "CREATE OR REPLACE TABLE"}]
        elif query.startswith("SELECT COUNT(*)"):
            df.first.return_value = {"cnt": 42}
        return df

    spark.sql.side_effect = _sql
    runner = SQLRunner(spark, settings, sql_root=Path("sql"))
    obs = ObservabilityContext(run_id=settings.run_id)
    manager = DeltaManager(spark, settings)

    staging_versions = manager.build_gold_staging(runner, observability=obs, entities=["dim_orgao"])
    gold_versions = manager.promote_staging_to_gold(entities=["dim_orgao"], observability=obs)

    assert staging_versions["dim_orgao"] == 4
    assert gold_versions["dim_orgao"] == 4
    assert all("DROP TABLE" not in q.upper() for q in executed_sqls)
    assert any(
        "CREATE OR REPLACE TABLE workspace.gold.dim_orgao" in q
        and "delta.enableChangeDataFeed" in q
        and "interval 30 days" in q
        for q in executed_sqls
    )
    assert len(obs.steps) == 2
    assert obs.steps[1].delta_version == 4
    assert obs.steps[1].rows_out == 42


def test_delta_manager_maintenance_time_travel_and_cdf() -> None:
    settings = _make_settings()
    spark = MagicMock()
    spark.sql.return_value.collect.return_value = [{"version": 7}]
    manager = DeltaManager(spark, settings)

    manager.optimize_and_vacuum(["workspace.gold.fct_convenios"])
    calls = [c.args[0] for c in spark.sql.call_args_list]
    assert "OPTIMIZE workspace.gold.fct_convenios" in calls
    assert "VACUUM workspace.gold.fct_convenios RETAIN 720 HOURS" in calls

    with pytest.raises(ValueError, match=">= 168"):
        manager.optimize_and_vacuum(["workspace.gold.fct_convenios"], retention_hours=24)

    history = manager.describe_history("workspace.gold.fct_convenios", limit=5)
    assert history == [{"version": 7}]

    manager.read_version_as_of("workspace.gold.fct_convenios", 3)
    manager.read_cdf_changes("workspace.gold.fct_convenios", 2, 5)
    all_calls = [c.args[0] for c in spark.sql.call_args_list]
    assert "SELECT * FROM workspace.gold.fct_convenios VERSION AS OF 3" in all_calls
    assert "SELECT * FROM table_changes('workspace.gold.fct_convenios', 2, 5)" in all_calls


def test_catalog_commenter_covers_all_gold_tables() -> None:
    settings = _make_settings()
    spark = MagicMock()
    commenter = CatalogCommenter(spark, settings)

    assert len(GOLD_CATALOG_COMMENTS) == 9
    executed = commenter.apply_comments()
    assert executed > 9
    sql_calls = [c.args[0] for c in spark.sql.call_args_list]
    assert any(q.startswith("COMMENT ON TABLE workspace.gold.dim_tempo IS") for q in sql_calls)
    assert any(
        q.startswith("ALTER TABLE workspace.gold.fct_convenios ALTER COLUMN id_convenio COMMENT")
        for q in sql_calls
    )


def test_delta_manager_prune_landing_partitions_preserves_latest(tmp_path: Path) -> None:
    settings = _make_settings()
    manager = DeltaManager(MagicMock(), settings)

    old_part = tmp_path / "ibge_municipios" / "ano=2025" / "mes=01" / "dia=01"
    fresh_part = tmp_path / "ibge_municipios" / "ano=2025" / "mes=06" / "dia=01"
    for p, dt in ((old_part, "2025-01-01"), (fresh_part, "2025-06-01")):
        p.mkdir(parents=True, exist_ok=True)
        (p / "data.json").write_text('[{"id": 1}]', encoding="utf-8")
        (p / "_manifest.json").write_text(
            json.dumps({"extraction_date": dt, "record_count": 1}),
            encoding="utf-8",
        )

    removed = manager.prune_landing_partitions(
        tmp_path, retention_days=90, reference_date=date(2026, 12, 29)
    )
    assert str(old_part) in removed
    assert not old_part.exists()
    # Even though fresh_part is >90 days old, it is the latest valid snapshot so it is preserved
    assert fresh_part.exists()

    with pytest.raises(ValueError, match=">= 7"):
        manager.prune_landing_partitions(tmp_path, retention_days=3)
