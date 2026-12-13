"""Unit tests for 3-layer config loading, PipelineSettings, SQL guard, and secret redaction."""

from __future__ import annotations

import json
import logging
from datetime import date
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from src.config.api_config_loader import load_api_configs
from src.config.settings import PipelineSettings, resolve_date_window, validate_sql_identifier
from src.core.exceptions import ConfigValidationError, SQLIdentifierError
from src.core.logger import (
    JsonFormatter,
    clear_registered_secrets,
    redact_mapping,
    redact_text,
    register_secret,
    set_run_id,
)


def test_load_real_project_api_configs(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TRANSPARENCIA_API_KEY", "test-cgu-secret-value")
    configs = load_api_configs(Path("config/apis"), max_pages_override=10)

    assert set(configs.keys()) == {
        "convenios",
        "emendas",
        "ibge_municipios",
        "ibge_populacao",
        "ibge_ipca",
        "bcb_ptax",
        "bcb_focus",
    }
    assert configs["convenios"].max_pages == 10
    assert configs["convenios"].build_headers()["chave-api-dados"] == "test-cgu-secret-value"
    assert "api_key='test-cgu-secret-value'" not in repr(configs["convenios"])
    assert configs["ibge_ipca"].full_url(periods="202501").endswith("/periodos/202501/variaveis/63")
    clear_registered_secrets()


def test_load_api_configs_prefers_dbutils_secrets() -> None:
    dbutils = MagicMock()
    dbutils.secrets.get.return_value = "secret-from-databricks"
    configs = load_api_configs(Path("config/apis"), dbutils=dbutils, env_fallback=False)

    dbutils.secrets.get.assert_called_once_with(
        scope="gov-br-lakehouse",
        key="TRANSPARENCIA_API_KEY",
    )
    assert configs["convenios"].api_key == "secret-from-databricks"
    clear_registered_secrets()


def test_load_api_configs_validation_errors(tmp_path: Path) -> None:
    with pytest.raises(ConfigValidationError):
        load_api_configs(tmp_path / "missing")

    bad_dir = tmp_path / "apis"
    bad_dir.mkdir()
    (bad_dir / "bad.json").write_text(
        json.dumps(
            {
                "domain": "x",
                "auth_type": "none",
                "entities": {
                    "e1": {
                        "base_url": "http://insecure.gov.br",
                        "endpoint": "/v1/data",
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ConfigValidationError):
        load_api_configs(bad_dir)


def test_pipeline_settings_auto_window_and_widgets(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TRANSPARENCIA_API_KEY", "dummy-key-1234")
    dbutils = MagicMock()
    widget_values = {
        "catalog": "workspace",
        "start_date": "AUTO",
        "end_date": "AUTO",
        "load_mode": "incremental",
        "entities": "convenios,bcb_ptax",
        "max_pages_override": "25",
        "run_id": "run-999",
    }
    dbutils.widgets.get.side_effect = lambda name: widget_values[name]
    dbutils.secrets.get.return_value = "dummy-key-1234"

    settings = PipelineSettings.from_runtime(
        config_dir="config/apis",
        dbutils=dbutils,
        reference_date=date(2026, 12, 12),
    )
    assert settings.start_date == date(2026, 11, 12)
    assert settings.end_date == date(2026, 12, 11)
    assert settings.start_date_br == "12/11/2026"
    assert settings.end_date_br == "11/12/2026"
    assert settings.entities == ("convenios", "bcb_ptax")
    assert settings.fqn("silver", "convenios") == "workspace.silver.convenios"
    assert (
        settings.landing_entity_path("convenios")
        == "/Volumes/workspace/landing/raw_apis/convenios/ano=2026/mes=12/dia=11"
    )
    clear_registered_secrets()


def test_resolve_date_window_rejects_inverted_or_bad_dates() -> None:
    with pytest.raises(ConfigValidationError):
        resolve_date_window("10/12/2026", "01/12/2026")
    with pytest.raises(ConfigValidationError):
        resolve_date_window("2026-12-01", "10/12/2026")


@pytest.mark.parametrize(
    "bad_identifier",
    [
        "",
        "123_invalid",
        "workspace; DROP TABLE silver.convenios",
        "catalog-with-dash",
        "a" * 64,
    ],
)
def test_validate_sql_identifier_blocks_injection(bad_identifier: str) -> None:
    with pytest.raises(SQLIdentifierError):
        validate_sql_identifier(bad_identifier)


def test_logger_redacts_registered_secrets_and_headers() -> None:
    clear_registered_secrets()
    register_secret("super-secret-cgu-key")
    set_run_id("run-abc-123")

    masked = redact_text("token=abc123 key super-secret-cgu-key")
    assert masked == "token=***REDACTED*** key ***REDACTED***"
    cleaned = redact_mapping(
        {"chave-api-dados": "xyz", "nested": {"Authorization": "Bearer abc.def"}}
    )
    assert cleaned == {
        "chave-api-dados": "***REDACTED***",
        "nested": {"Authorization": "***REDACTED***"},
    }

    formatter = JsonFormatter()
    record = logging.LogRecord(
        name="test",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg="Calling API with super-secret-cgu-key",
        args=(),
        exc_info=None,
    )
    formatted = json.loads(formatter.format(record))
    assert formatted["run_id"] == "run-abc-123"
    assert "super-secret-cgu-key" not in formatted["message"]
    clear_registered_secrets()


def test_pipeline_settings_default_catalog_and_schema_prefix(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TRANSPARENCIA_API_KEY", "dummy-key-1234")
    default_settings = PipelineSettings.from_runtime(
        config_dir="config/apis",
        reference_date=date(2026, 12, 12),
    )
    assert default_settings.catalog == "gov_br_lakehouse"
    assert default_settings.schema_prefix == ""
    assert default_settings.schema_gold == "gold"

    prefixed = PipelineSettings.from_runtime(
        config_dir="config/apis",
        overrides={"catalog": "workspace", "schema_prefix": "gov_br_"},
        reference_date=date(2026, 12, 12),
    )
    assert prefixed.fqn(prefixed.schema_gold, "dim_tempo") == "workspace.gov_br_gold.dim_tempo"
    assert prefixed.landing_base_path() == "/Volumes/workspace/gov_br_landing/raw_apis"

    with pytest.raises(SQLIdentifierError):
        PipelineSettings.from_runtime(
            config_dir="config/apis",
            overrides={"schema_prefix": "bad-prefix!"},
            reference_date=date(2026, 12, 12),
        )
    clear_registered_secrets()
