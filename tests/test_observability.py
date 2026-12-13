"""Unit tests for ObservabilityContext, VolumeAnomalyDetector, and OpsWriter."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest
from src.observability.anomaly import VolumeAnomalyDetector
from src.observability.ops_writer import OpsWriter
from src.observability.telemetry import ObservabilityContext


def test_observability_context_tracks_success_and_failure() -> None:
    ticks = iter([10.0, 10.25, 20.0, 20.1])
    ctx = ObservabilityContext(run_id="run-1", catalog="workspace")

    with ctx.track_step("silver", "convenios", time_fn=lambda: next(ticks)) as step:
        step.rows_in = 100
        step.rows_out = 98
        step.rows_quarantined = 2
        step.merge_inserted = 90
        step.merge_updated = 8

    assert len(ctx.steps) == 1
    assert ctx.steps[0].status == "SUCCESS"
    assert ctx.steps[0].duration_ms == pytest.approx(250.0)
    assert ctx.steps[0].rows_out == 98

    with (
        pytest.raises(RuntimeError),
        ctx.track_step("bronze", "emendas", time_fn=lambda: next(ticks)),
    ):
        raise RuntimeError("boom")

    assert len(ctx.steps) == 2
    assert ctx.steps[1].status == "FAILED"
    assert ctx.steps[1].duration_ms == pytest.approx(100.0)


def test_volume_anomaly_detector_scenarios() -> None:
    detector = VolumeAnomalyDetector()

    zero_res = detector.evaluate(
        layer="silver",
        entity="convenios",
        current_rows=0,
        historical_rows=[100, 110],
    )
    assert zero_res.severity == "CRITICAL"
    assert zero_res.is_anomaly is True

    drop_res = detector.evaluate(
        layer="silver",
        entity="convenios",
        current_rows=30,
        historical_rows=[100, 100, 100],
    )
    assert drop_res.severity == "WARNING"
    assert drop_res.is_anomaly is True
    assert drop_res.volume_delta_pct == pytest.approx(-70.0)

    spike_res = detector.evaluate(
        layer="silver",
        entity="convenios",
        current_rows=500,
        historical_rows=[100, 100],
    )
    assert spike_res.severity == "WARNING"
    assert spike_res.is_anomaly is True

    ok_res = detector.evaluate(
        layer="silver",
        entity="convenios",
        current_rows=115,
        historical_rows=[100, 110, 90],
    )
    assert ok_res.severity == "OK"
    assert ok_res.is_anomaly is False

    no_hist = detector.evaluate(
        layer="silver",
        entity="convenios",
        current_rows=50,
        historical_rows=[],
    )
    assert no_hist.severity == "OK"
    assert no_hist.is_anomaly is False


def test_ops_writer_fail_safe_and_spark_append() -> None:
    local_writer = OpsWriter(spark=None, catalog="workspace")
    assert local_writer.table_fqn("pipeline_run_audit") == "workspace.ops.pipeline_run_audit"
    assert local_writer.write_pipeline_run_audit({"run_id": "r1"}) is False
    assert local_writer.write("layer_step_metrics", []) is True

    with pytest.raises(ValueError):
        local_writer.table_fqn("unknown_table")

    spark = MagicMock()
    write_df = spark.createDataFrame.return_value.write
    writer_chain = write_df.format.return_value.mode.return_value.option.return_value
    ops_writer = OpsWriter(spark=spark, catalog="workspace")

    assert ops_writer.write_api_call_telemetry([{"run_id": "r1", "entity": "convenios"}]) is True
    writer_chain.saveAsTable.assert_called_once_with("workspace.ops.api_call_telemetry")

    spark.createDataFrame.side_effect = RuntimeError("delta lock conflict")
    assert ops_writer.write_data_quality_history([{"run_id": "r1"}]) is False


def test_ops_writer_strips_all_empty_collections() -> None:
    spark = MagicMock()
    writer = OpsWriter(spark=spark, catalog="workspace")
    rows = [
        {"run_id": "r1", "entity": "cgu", "unmapped_status_codes": [], "latencies_ms": [12.5]},
        {"run_id": "r1", "entity": "ibge", "unmapped_status_codes": [], "latencies_ms": [8.0]},
    ]
    assert writer.write_api_call_telemetry(rows) is True
    passed_rows = spark.createDataFrame.call_args[0][0]
    assert all("unmapped_status_codes" not in row for row in passed_rows)
    assert all("latencies_ms" in row for row in passed_rows)
