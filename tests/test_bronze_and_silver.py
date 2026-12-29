"""Unit tests for E04: BronzeIngestor, SQLRunner, SilverUpserter, and Silver SQL contracts."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from src.bronze.ingestor import QUARANTINE_TABLE, BronzeIngestor
from src.config.settings import PipelineSettings
from src.core.exceptions import (
    ConfigValidationError,
    DataQualityError,
    SQLIdentifierError,
    StorageError,
)
from src.observability.telemetry import ObservabilityContext
from src.transformers.silver_upserter import (
    SILVER_QUARANTINE_TABLE,
    SILVER_TABLE_SPECS,
    SilverUpserter,
    build_merge_sql,
)
from src.transformers.sql_runner import SQLRunner, split_sql_statements


def _make_settings(**overrides: str) -> PipelineSettings:
    base = {
        "catalog": "workspace",
        "start_date": "01/01/2026",
        "end_date": "10/01/2026",
        "load_mode": "incremental",
        "run_id": "run-e04-001",
    }
    base.update(overrides)
    return PipelineSettings.from_runtime(
        config_dir="config/apis", overrides=base, env_fallback=False
    )


class _FakeCol:
    def __init__(self, name: str) -> None:
        self.name = name

    def isNotNull(self) -> str:  # noqa: N802
        return f"{self.name} IS NOT NULL"

    def isNull(self) -> str:  # noqa: N802
        return f"{self.name} IS NULL"

    def alias(self, alias_name: str) -> str:
        return f"{self.name} AS {alias_name}"


class _FakeFunctions:
    @staticmethod
    def col(name: str) -> _FakeCol:
        return _FakeCol(name)

    @staticmethod
    def lit(value: object) -> _FakeCol:
        return _FakeCol(repr(value))

    @staticmethod
    def current_timestamp() -> _FakeCol:
        return _FakeCol("current_timestamp()")


def _make_fake_df(rows: int, columns: list[str]) -> MagicMock:
    df = MagicMock()
    df.columns = columns
    df.count.return_value = rows
    df.filter.return_value = df
    df.drop.return_value = df
    df.select.return_value = df
    df.withColumn.return_value = df

    writer = MagicMock()
    writer.format.return_value = writer
    writer.mode.return_value = writer
    writer.option.return_value = writer
    df.write = writer
    return df


def test_settings_time_travel_retention_validation() -> None:
    settings = _make_settings()
    assert settings.time_travel_retention_days == 30
    assert settings.retention_hours == 720

    custom = _make_settings(time_travel_retention_days="14")
    assert custom.time_travel_retention_days == 14
    assert custom.retention_hours == 336

    with pytest.raises(ConfigValidationError):
        _make_settings(time_travel_retention_days="3")

    with pytest.raises(ConfigValidationError):
        _make_settings(time_travel_retention_days="invalid")


def test_bronze_ingestor_incremental_quarantine_and_audit() -> None:
    settings = _make_settings(load_mode="incremental")
    obs = ObservabilityContext(run_id=settings.run_id)

    raw_df = _make_fake_df(10, ["id", "valor", "_corrupt_record"])
    corrupt_df = _make_fake_df(2, ["_corrupt_record"])
    valid_df = _make_fake_df(8, ["id", "valor"])

    raw_df.filter.side_effect = [corrupt_df, valid_df]

    spark = MagicMock()
    reader = MagicMock()
    reader.option.return_value = reader
    reader.json.return_value = raw_df
    spark.read = reader

    history_df = MagicMock()
    history_df.collect.return_value = [{"version": 4}]
    spark.sql.return_value = history_df

    ingestor = BronzeIngestor(
        spark,
        settings,
        observability=obs,
        spark_functions=_FakeFunctions(),
    )
    result = ingestor.ingest_entity("transparencia_convenios", extraction_date=date(2026, 1, 10))

    assert result.rows_in == 10
    assert result.rows_out == 8
    assert result.rows_quarantined == 2
    assert result.delta_version == 4
    assert result.target_table == "workspace.bronze.transparencia_convenios"
    assert result.quarantine_table == f"workspace.bronze.{QUARANTINE_TABLE}"

    corrupt_df.write.saveAsTable.assert_called_once_with(f"workspace.bronze.{QUARANTINE_TABLE}")
    valid_df.write.saveAsTable.assert_called_once_with("workspace.bronze.transparencia_convenios")

    write_options = [call.args for call in valid_df.write.option.call_args_list]
    assert ("replaceWhere", "_extraction_date = '2026-01-10'") in write_options
    assert ("mergeSchema", "true") in write_options

    meta_opt = dict(write_options)["userMetadata"]
    assert json.loads(meta_opt)["run_id"] == "run-e04-001"

    sql_calls = [call.args[0] for call in spark.sql.call_args_list]
    assert any(
        "delta.logRetentionDuration" in sql and "interval 30 days" in sql for sql in sql_calls
    )

    assert len(obs.steps) == 1
    assert obs.steps[0].delta_version == 4
    assert obs.steps[0].rows_quarantined == 2


def test_bronze_ingestor_full_mode_and_error_wrapping() -> None:
    settings = _make_settings(load_mode="full")
    raw_df = _make_fake_df(5, ["id", "valor"])

    spark = MagicMock()
    reader = MagicMock()
    reader.option.return_value = reader
    reader.json.return_value = raw_df
    spark.read = reader
    spark.sql.return_value.collect.return_value = [{"version": 1}]

    ingestor = BronzeIngestor(spark, settings, spark_functions=_FakeFunctions())
    result = ingestor.ingest_entity("bcb_ptax")
    assert result.rows_quarantined == 0
    assert result.delta_version == 1

    reader_opts = [call.args for call in reader.option.call_args_list]
    assert ("recursiveFileLookup", "true") in reader_opts
    write_opts = [call.args[0] for call in raw_df.write.option.call_args_list]
    assert "replaceWhere" not in write_opts

    spark.read.option.side_effect = RuntimeError("Volume unreachable")
    with pytest.raises(StorageError, match="Failed Bronze ingestion"):
        ingestor.ingest_entity("bcb_ptax")


def test_bronze_ingestor_skips_when_landing_skipped_by_cadence(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    fresh_part = tmp_path / "ibge_municipios" / "ano=2026" / "mes=01" / "dia=05"
    fresh_part.mkdir(parents=True, exist_ok=True)
    (fresh_part / "data.json").write_text('[{"id": 1}]', encoding="utf-8")
    (fresh_part / "_manifest.json").write_text(
        json.dumps({"extraction_date": "2026-01-05", "record_count": 5570}),
        encoding="utf-8",
    )

    monkeypatch.setattr(PipelineSettings, "landing_base_path", lambda self: str(tmp_path))
    settings = _make_settings(load_mode="incremental", end_date="10/01/2026")

    spark = MagicMock()
    spark.catalog.tableExists.return_value = True
    spark.sql.return_value.collect.return_value = [{"version": 7}]

    ingestor = BronzeIngestor(spark, settings, spark_functions=_FakeFunctions())
    result = ingestor.ingest_entity("ibge_municipios", extraction_date=date(2026, 1, 10))

    assert result.rows_in == 0
    assert result.rows_out == 0
    assert result.rows_quarantined == 0
    assert result.delta_version == 7
    assert spark.read.option.call_count == 0


def test_sql_runner_rendering_splitting_and_guards(tmp_path: Path) -> None:
    settings = _make_settings()
    sql_file = tmp_path / "sample.sql"
    sql_file.write_text(
        "-- comment :ignored_in_comment;\n"
        "SELECT :catalog AS c, '12:00:00' AS ts, ';' AS semi "
        "FROM IDENTIFIER(:catalog || '.' || :schema_bronze || '.t');\n"
        "SELECT :run_date AS d;",
        encoding="utf-8",
    )

    spark = MagicMock()
    runner = SQLRunner(spark, settings, sql_root=tmp_path)
    results = runner.run_file("sample.sql")
    assert len(results) == 2
    assert spark.sql.call_count == 2
    first_sql = spark.sql.call_args_list[0].args[0]
    assert "'12:00:00'" in first_sql
    assert "IDENTIFIER('workspace' || '.' || 'bronze' || '.t')" in first_sql

    with pytest.raises(SQLIdentifierError):
        runner.render_sql(
            "SELECT * FROM IDENTIFIER(:bad_table)",
            extra_params={"bad_table": "x; DROP TABLE"},
        )

    with pytest.raises(ConfigValidationError, match="Unresolved SQL parameter markers"):
        runner.render_sql("SELECT * FROM IDENTIFIER(:missing_var)")

    with pytest.raises(ConfigValidationError, match="Deprecated"):
        runner.render_sql("SELECT * FROM ${catalog}.${schema_bronze}.t")

    assert split_sql_statements("/* block ; */ SELECT 1; SELECT ';' ;") == [
        "SELECT 1",
        "SELECT ';'",
    ]


def test_all_silver_sql_templates_render_and_satisfy_contracts() -> None:
    settings = _make_settings()
    runner = SQLRunner(MagicMock(), settings, sql_root="sql")

    for entity, spec in SILVER_TABLE_SPECS.items():
        rendered = runner.load_and_render(spec.sql_file)
        statements = split_sql_statements(rendered)
        assert len(statements) == 1, f"{entity} must have a single SELECT statement"
        assert "_record_hash" in rendered, f"{entity} must compute _record_hash"
        assert "${" not in rendered

    convenios_sql = runner.load_and_render("silver/01_convenios.sql")
    assert "PESSOA_FISICA_PROTEGIDA_LGPD" in convenios_sql
    assert "LENGTH(raw_uf_sigla) > 2 AND LENGTH(raw_uf_nome) = 2" in convenios_sql

    ipca_sql = runner.load_and_render("silver/04_ibge_ipca_regional.sql")
    assert ipca_sql.count("LATERAL VIEW EXPLODE") == 3

    focus_sql = runner.load_and_render("silver/06_bcb_focus_mensal.sql")
    assert "= 'IPCA'" in focus_sql

    for spec in SILVER_TABLE_SPECS.values():
        silver_sql = runner.load_and_render(spec.sql_file)
        assert "NAMED_STRUCT(" in silver_sql
        assert "TO_JSON(" in silver_sql
        assert "QUALIFY ROW_NUMBER() OVER" in silver_sql


def test_silver_upserter_create_and_merge_with_cdf_and_metrics() -> None:
    settings = _make_settings()
    obs = ObservabilityContext(run_id=settings.run_id)
    runner = SQLRunner(MagicMock(), settings, sql_root="sql")

    spark = MagicMock()
    runner._spark = spark
    spark.table.return_value.count.return_value = 12
    spark.catalog.tableExists.return_value = False
    spark.sql.return_value.collect.return_value = [{"version": 0}]

    upserter = SilverUpserter(spark, settings, sql_runner=runner, observability=obs)
    spec = SILVER_TABLE_SPECS["bcb_dolar_mensal"]

    res_create = upserter.upsert(spec)
    assert res_create.created_table is True
    assert res_create.merge_inserted == 12
    assert res_create.merge_updated == 0
    assert res_create.delta_version == 0

    sql_create = "\n".join(call.args[0] for call in spark.sql.call_args_list)
    assert "CLUSTER BY (ano_mes)" in sql_create
    assert "'delta.enableChangeDataFeed' = 'true'" in sql_create
    assert "'delta.logRetentionDuration' = 'interval 30 days'" in sql_create

    spark.reset_mock()
    spark.table.return_value.count.return_value = 12
    spark.catalog.tableExists.return_value = True
    spark.sql.return_value.collect.return_value = [
        {
            "version": 2,
            "operationMetrics": {"numTargetRowsInserted": "3", "numTargetRowsUpdated": "1"},
        }
    ]

    res_merge = upserter.upsert(spec)
    assert res_merge.created_table is False
    assert res_merge.merge_inserted == 3
    assert res_merge.merge_updated == 1
    assert res_merge.delta_version == 2

    conf_calls = [call.args for call in spark.conf.set.call_args_list]
    assert conf_calls[0][0] == "spark.databricks.delta.commitInfo.userMetadata"
    assert json.loads(conf_calls[0][1])["run_id"] == "run-e04-001"
    assert conf_calls[-1] == ("spark.databricks.delta.commitInfo.userMetadata", "")

    assert len(obs.steps) == 2
    assert obs.steps[1].merge_inserted == 3
    assert obs.steps[1].merge_updated == 1
    assert obs.steps[1].delta_version == 2

    merge_sql = build_merge_sql("workspace.silver.t", "tmp_t", ("id",))
    assert "target._record_hash <> source._record_hash" in merge_sql


def test_silver_upserter_semantic_quarantine_and_circuit_breaker() -> None:
    settings = _make_settings()
    obs = ObservabilityContext(run_id=settings.run_id)
    runner = SQLRunner(MagicMock(), settings, sql_root="sql")
    spark = MagicMock()
    runner._spark = spark
    upserter = SilverUpserter(spark, settings, sql_runner=runner, observability=obs)
    spec = SILVER_TABLE_SPECS["convenios"]

    # Case 1: 1 invalid row out of 20 (5% <= 10% limit) -> quarantine & proceed
    quarantine_df = _make_fake_df(1, ["_run_id", "raw_record_json"])

    def _sql_ok(query: str) -> MagicMock:
        if "SELECT COUNT(*) AS cnt FROM" in query:
            return MagicMock(first=MagicMock(return_value={"cnt": 1}))
        if "TO_JSON(STRUCT(*))" in query:
            return quarantine_df
        if query.startswith("DESCRIBE HISTORY"):
            return MagicMock(
                collect=MagicMock(
                    return_value=[
                        {
                            "version": 3,
                            "operationMetrics": {
                                "numTargetRowsInserted": "19",
                                "numTargetRowsUpdated": "0",
                            },
                        }
                    ]
                )
            )
        return MagicMock()

    spark.table.return_value.count.return_value = 20
    spark.catalog.tableExists.return_value = True
    spark.sql.side_effect = _sql_ok

    res = upserter.upsert(spec)
    assert res.rows_staged == 20
    assert res.rows_quarantined == 1
    assert obs.steps[0].rows_quarantined == 1
    quarantine_df.write.saveAsTable.assert_called_once_with(
        f"workspace.silver.{SILVER_QUARANTINE_TABLE}"
    )

    # Case 2: 5 invalid rows out of 20 (25% > 10% limit) -> circuit breaker trips
    spark.reset_mock()
    quarantine_df_high = _make_fake_df(5, ["_run_id", "raw_record_json"])

    def _sql_trip(query: str) -> MagicMock:
        if "SELECT COUNT(*) AS cnt FROM" in query:
            return MagicMock(first=MagicMock(return_value={"cnt": 5}))
        if "TO_JSON(STRUCT(*))" in query:
            return quarantine_df_high
        return MagicMock()

    spark.table.return_value.count.return_value = 20
    spark.sql.side_effect = _sql_trip
    with pytest.raises(DataQualityError, match="circuit breaker"):
        upserter.upsert(spec)
