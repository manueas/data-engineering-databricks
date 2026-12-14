"""Contract tests for Databricks notebooks and the 11-task Serverless Workflow JSON."""

from __future__ import annotations

import ast
import json
from pathlib import Path

EXPECTED_NOTEBOOKS = (
    "00_preflight_ops.py",
    "01_ingestao_apis_landing.py",
    "99_gate_validator.py",
    "02_camada_bronze.py",
    "03_camada_silver_upsert.py",
    "04_camada_gold_staging.py",
    "05_quality_wap_publish_governanca.py",
    "06_smoke_test_bi_e_exploracao.py",
    "07_ops_audit_summary.py",
)

EXPECTED_TASK_CHAIN = [
    "00_preflight_ops",
    "01_ingestao_apis_landing",
    "gate_01_landing",
    "02_camada_bronze",
    "gate_02_bronze",
    "03_camada_silver_upsert",
    "gate_03_silver",
    "04_camada_gold_staging",
    "05_quality_wap_publish_governanca",
    "06_smoke_test_bi_e_exploracao",
    "07_ops_audit_summary",
]


def test_all_expected_notebooks_exist_with_databricks_header_and_valid_syntax() -> None:
    notebooks_dir = Path("notebooks")
    for filename in EXPECTED_NOTEBOOKS:
        path = notebooks_dir / filename
        assert path.exists(), f"Missing notebook: {path}"
        content = path.read_text(encoding="utf-8")
        header = "# Databricks notebook source"
        assert content.startswith(header), f"{filename} missing Databricks header"
        assert "register_common_widgets" in content
        ast.parse(content, filename=str(path))


def test_workflow_json_defines_11_serverless_tasks_and_schedule() -> None:
    workflow_path = Path("workflows/gov_br_lakehouse_job.json")
    assert workflow_path.exists()
    job = json.loads(workflow_path.read_text(encoding="utf-8"))

    assert job["max_concurrent_runs"] == 1
    assert job["performance_target"] == "PERFORMANCE_OPTIMIZED"
    assert job["tags"] == {
        "project": "gov-br-lakehouse",
        "domain": "financas-publicas-macro",
        "architecture": "medallion-wap",
        "catalog": "gov_br_lakehouse",
        "env": "prod",
        "sla": "daily-06h-brt-15m",
    }
    assert job["health"] == {
        "rules": [
            {
                "metric": "RUN_DURATION_SECONDS",
                "op": "GREATER_THAN",
                "value": 900,
            }
        ]
    }
    assert job["email_notifications"] == {
        "on_failure": ["emanuelsous@gmail.com"],
        "on_duration_warning_threshold_exceeded": ["emanuelsous@gmail.com"],
        "no_alert_for_skipped_runs": True,
    }
    assert job["notification_settings"] == {
        "no_alert_for_skipped_runs": True,
        "no_alert_for_canceled_runs": False,
    }
    assert job["schedule"] == {
        "quartz_cron_expression": "0 0 6 * * ?",
        "timezone_id": "America/Sao_Paulo",
        "pause_status": "UNPAUSED",
    }
    serverless_envs = [
        e for e in job["environments"] if e["environment_key"] == "serverless_default"
    ]
    assert len(serverless_envs) == 1
    assert serverless_envs[0]["spec"]["client"] == "4"

    param_defaults = {p["name"]: p["default"] for p in job["parameters"]}
    assert param_defaults["catalog"] == "gov_br_lakehouse"
    assert param_defaults["schema_prefix"] == ""
    assert param_defaults["load_mode"] == "incremental"

    tasks = job["tasks"]
    assert [t["task_key"] for t in tasks] == EXPECTED_TASK_CHAIN

    by_key = {t["task_key"]: t for t in tasks}
    assert by_key["01_ingestao_apis_landing"]["max_retries"] == 2
    for gate_key in (
        "gate_01_landing",
        "gate_02_bronze",
        "gate_03_silver",
        "05_quality_wap_publish_governanca",
    ):
        assert by_key[gate_key]["max_retries"] == 0

    assert by_key["07_ops_audit_summary"]["run_if"] == "ALL_DONE"

    for idx in range(1, len(EXPECTED_TASK_CHAIN)):
        curr = by_key[EXPECTED_TASK_CHAIN[idx]]
        prev_key = EXPECTED_TASK_CHAIN[idx - 1]
        assert curr["depends_on"] == [{"task_key": prev_key}]
        assert curr["environment_key"] == "serverless_default"
        notebook_file = f"{curr['notebook_task']['notebook_path']}.py"
        assert Path(notebook_file).exists(), f"Workflow references missing {notebook_file}"


def test_backfill_workflow_json_parallel_fan_out_contract() -> None:
    raw_job = Path("workflows/gov_br_lakehouse_backfill_job.json").read_text(encoding="utf-8")
    job = json.loads(raw_job)
    assert job["name"] == "gov-br-lakehouse-historical-backfill"
    assert job["performance_target"] == "PERFORMANCE_OPTIMIZED"
    assert job["schedule"]["pause_status"] == "PAUSED"

    param_defaults = {p["name"]: p["default"] for p in job["parameters"]}
    assert param_defaults["load_mode"] == "full"
    assert "years_json" in param_defaults

    by_key = {t["task_key"]: t for t in job["tasks"]}
    fan_out = by_key["01_backfill_landing_por_ano"]["for_each_task"]
    assert fan_out["concurrency"] == 3
    assert fan_out["inputs"] == "{{job.parameters.years_json}}"
    assert fan_out["task"]["notebook_task"]["notebook_path"] == "notebooks/01_ingestao_apis_landing"
    assert by_key["02_camada_bronze"]["depends_on"] == [{"task_key": "01_backfill_landing_por_ano"}]
    assert by_key["07_ops_audit_summary"]["run_if"] == "ALL_DONE"
