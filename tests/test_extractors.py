"""Unit tests for extractors: windows, OData, anti-loop, truncation, manifest, fallback."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from src.config.settings import PipelineSettings
from src.core.exceptions import APIError, APIPaginationLoopError
from src.core.http_client import ResilientHTTPClient
from src.core.logger import clear_registered_secrets
from src.extractors.bcb_extractor import BCBFocusExtractor, BCBPTAXExtractor, build_yearly_windows
from src.extractors.ibge_extractor import (
    IBGEIpcaExtractor,
    IBGEMunicipiosExtractor,
    IBGEPopulacaoExtractor,
    build_year_month_periods,
    chunk_periods,
)
from src.extractors.registry import EXTRACTOR_REGISTRY, build_extractor
from src.extractors.transparencia_extractor import (
    EmendasExtractor,
    TransparenciaConveniosExtractor,
    build_monthly_windows,
)


def _make_settings(
    monkeypatch: pytest.MonkeyPatch,
    *,
    start: str = "01/01/2025",
    end: str = "15/02/2025",
    max_pages: str = "",
) -> PipelineSettings:
    monkeypatch.setenv("TRANSPARENCIA_API_KEY", "dummy-cgu-key")
    overrides = {
        "catalog": "workspace",
        "start_date": start,
        "end_date": end,
        "load_mode": "incremental",
        "entities": "all",
        "run_id": "test-run-e03",
    }
    if max_pages:
        overrides["max_pages_override"] = max_pages
    settings = PipelineSettings.from_runtime(config_dir="config/apis", overrides=overrides)
    clear_registered_secrets()
    return settings


def test_build_monthly_and_yearly_windows_and_ibge_chunks() -> None:
    windows = build_monthly_windows(date(2025, 1, 1), date(2025, 2, 15))
    assert windows == [
        (date(2025, 1, 1), date(2025, 1, 31)),
        (date(2025, 2, 1), date(2025, 2, 15)),
    ]
    windows_30 = build_monthly_windows(date(2025, 1, 1), date(2025, 2, 15), max_days=30)
    assert windows_30[0] == (date(2025, 1, 1), date(2025, 1, 30))
    assert build_yearly_windows(date(2024, 11, 1), date(2025, 2, 10)) == [
        (date(2024, 11, 1), date(2024, 12, 31)),
        (date(2025, 1, 1), date(2025, 2, 10)),
    ]
    periods = build_year_month_periods(date(2024, 1, 1), date(2025, 2, 1))
    assert len(periods) == 14
    chunks = chunk_periods(periods, chunk_size=12)
    assert len(chunks) == 2
    assert chunks[1] == "202501|202502"


def test_registry_builds_all_seven_entities(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = _make_settings(monkeypatch)
    http_client = MagicMock(spec=ResilientHTTPClient)
    for entity in EXTRACTOR_REGISTRY:
        extractor = build_extractor(entity, settings, http_client)
        assert extractor.config.entity == entity
        assert len(extractor.build_requests()) >= 1

    with pytest.raises(ValueError):
        build_extractor("unknown_entity", settings, http_client)


def test_convenios_extractor_pagination_and_atomic_manifest(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    settings = _make_settings(monkeypatch, start="01/01/2025", end="15/01/2025")
    http_client = MagicMock(spec=ResilientHTTPClient)
    http_client.preflight_check.return_value = True
    http_client.get_json.side_effect = [
        [{"id": 1}, {"id": 2}],
        [],
    ]

    extractor = TransparenciaConveniosExtractor(
        settings.api_configs["convenios"],
        settings,
        http_client,
    )
    result = extractor.run(output_base_dir=tmp_path)

    assert result.record_count == 2
    assert result.pages_fetched == 2
    assert result.is_truncated is False
    assert result.loop_detected is False
    assert result.is_stale_fallback is False

    manifest = json.loads(Path(result.manifest_path).read_text(encoding="utf-8"))
    assert manifest["record_count"] == 2
    assert manifest["run_id"] == "test-run-e03"
    assert json.loads(Path(result.data_path).read_text(encoding="utf-8")) == [{"id": 1}, {"id": 2}]


def test_anti_loop_sha256_breaks_and_can_raise(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    settings = _make_settings(monkeypatch, start="01/01/2025", end="15/01/2025")
    http_client = MagicMock(spec=ResilientHTTPClient)
    http_client.preflight_check.return_value = True
    repeated = [{"codigoEmenda": "2025001"}]
    http_client.get_json.side_effect = [repeated, repeated]

    extractor = EmendasExtractor(settings.api_configs["emendas"], settings, http_client)
    res = extractor.run(output_base_dir=tmp_path)
    assert res.loop_detected is True
    assert res.record_count == 1

    http_client.get_json.side_effect = [repeated, repeated]
    strict_extractor = EmendasExtractor(
        settings.api_configs["emendas"],
        settings,
        http_client,
        fail_on_pagination_loop=True,
    )
    with pytest.raises(APIPaginationLoopError):
        strict_extractor.run(output_base_dir=tmp_path)


def test_max_pages_truncation_flag(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    settings = _make_settings(monkeypatch, start="01/01/2025", end="15/01/2025", max_pages="2")
    http_client = MagicMock(spec=ResilientHTTPClient)
    http_client.preflight_check.return_value = True
    http_client.get_json.side_effect = [[{"id": 1}], [{"id": 2}]]

    extractor = TransparenciaConveniosExtractor(
        settings.api_configs["convenios"],
        settings,
        http_client,
    )
    res = extractor.run(output_base_dir=tmp_path)
    assert res.is_truncated is True
    assert res.record_count == 2


def test_bcb_focus_odata_pagination_and_unwrapping(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    settings = _make_settings(monkeypatch, start="01/01/2025", end="15/01/2025")
    http_client = MagicMock(spec=ResilientHTTPClient)
    http_client.preflight_check.return_value = True
    page_one = {"@odata.context": "meta", "value": [{"Mediana": 0.45}] * 1000}
    page_two = {"@odata.context": "meta", "value": [{"Mediana": 0.42}]}
    http_client.get_json.side_effect = [page_one, page_two]

    extractor = BCBFocusExtractor(settings.api_configs["bcb_focus"], settings, http_client)
    res = extractor.run(output_base_dir=tmp_path)

    assert res.record_count == 1001
    assert res.pages_fetched == 2
    first_call_params = http_client.get_json.call_args_list[0].kwargs["params"]
    assert "Indicador eq 'IPCA'" in first_call_params["$filter"]
    assert "Data ge '2025-01-01'" in first_call_params["$filter"]
    assert "Data le '2025-01-15'" in first_call_params["$filter"]
    assert first_call_params["$orderby"] == "Data asc"
    second_call_params = http_client.get_json.call_args_list[1].kwargs["params"]
    assert second_call_params["$skip"] == 1000


def test_bcb_focus_short_incremental_expands_14_days(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = _make_settings(monkeypatch, start="08/12/2026", end="14/12/2026")
    http_client = MagicMock(spec=ResilientHTTPClient)
    focus = BCBFocusExtractor(settings.api_configs["bcb_focus"], settings, http_client)
    reqs = focus.build_requests()
    assert len(reqs) == 1
    assert "Data ge '2026-11-30'" in reqs[0].params["$filter"]
    assert "Data le '2026-12-14'" in reqs[0].params["$filter"]


def test_ibge_and_bcb_ptax_requests_and_stale_fallback(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    settings = _make_settings(monkeypatch, start="01/01/2025", end="15/01/2025")
    http_client = MagicMock(spec=ResilientHTTPClient)
    http_client.preflight_check.return_value = True
    http_client.get_json.return_value = [{"id": 3550308, "nome": "São Paulo"}]

    # First run writes a valid snapshot on an earlier partition (2024-12-01, beyond 30d TTL)
    prior_settings = _make_settings(monkeypatch, start="01/11/2024", end="01/12/2024")
    muni_prior = IBGEMunicipiosExtractor(
        prior_settings.api_configs["ibge_municipios"],
        prior_settings,
        http_client,
    )
    prior_res = muni_prior.run(output_base_dir=tmp_path)
    assert prior_res.is_stale_fallback is False

    # Second run fails preflight on 2025-01-15 -> uses stale fallback from 2025-01-14
    http_client.preflight_check.return_value = False
    muni_today = IBGEMunicipiosExtractor(
        settings.api_configs["ibge_municipios"],
        settings,
        http_client,
    )
    fallback_res = muni_today.run(output_base_dir=tmp_path)
    assert fallback_res.is_stale_fallback is True
    assert fallback_res.record_count == 1

    # Entity without stale fallback (bcb_ptax) must raise APIError
    ptax = BCBPTAXExtractor(settings.api_configs["bcb_ptax"], settings, http_client)
    with pytest.raises(APIError):
        ptax.run(output_base_dir=tmp_path)

    # Verify IBGE Populacao & IPCA request builders (including multi-table historical routing)
    pop = IBGEPopulacaoExtractor(settings.api_configs["ibge_populacao"], settings, http_client)
    ipca = IBGEIpcaExtractor(settings.api_configs["ibge_ipca"], settings, http_client)
    assert pop.build_requests()[0].params == {"localidades": "N3[all]"}
    ipca_reqs = ipca.build_requests()
    assert "/agregados/7060/" in ipca_reqs[0].url
    assert "202411|202412|202501" in ipca_reqs[0].url

    hist_settings = _make_settings(monkeypatch, start="01/01/2010", end="31/12/2021")
    hist_ipca = IBGEIpcaExtractor(
        hist_settings.api_configs["ibge_ipca"],
        hist_settings,
        http_client,
    )
    hist_urls = [r.url for r in hist_ipca.build_requests()]
    assert any("/agregados/2938/" in u and "201001" in u for u in hist_urls)
    assert any("/agregados/1419/" in u and "201901" in u for u in hist_urls)
    assert any("/agregados/7060/" in u and "202001" in u for u in hist_urls)


def test_cadence_guard_skips_fresh_and_runs_expired_or_full(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    fresh_part = tmp_path / "ibge_municipios" / "ano=2025" / "mes=02" / "dia=10"
    fresh_part.mkdir(parents=True, exist_ok=True)
    (fresh_part / "data.json").write_text('[{"id": 1}]', encoding="utf-8")
    (fresh_part / "_manifest.json").write_text(
        json.dumps({"extraction_date": "2025-02-10", "record_count": 5570}),
        encoding="utf-8",
    )

    client = MagicMock(spec=ResilientHTTPClient)
    client.preflight_check.return_value = True
    client.get_json.return_value = [{"id": 1, "nome": "Brasília"}]

    # 1. Incremental within TTL (5 days < 30) -> skip HTTP
    s_fresh = _make_settings(monkeypatch, start="08/02/2025", end="15/02/2025")
    ext_fresh = IBGEMunicipiosExtractor(s_fresh.api_configs["ibge_municipios"], s_fresh, client)
    res_fresh = ext_fresh.run(tmp_path)
    assert res_fresh.skipped_by_cadence is True
    assert res_fresh.record_count == 0
    assert client.preflight_check.call_count == 0
    assert client.get_json.call_count == 0

    # 2. Incremental expired TTL (33 days >= 30) -> fetch HTTP
    s_expired = _make_settings(monkeypatch, start="08/03/2025", end="15/03/2025")
    ext_expired = IBGEMunicipiosExtractor(
        s_expired.api_configs["ibge_municipios"], s_expired, client
    )
    res_expired = ext_expired.run(tmp_path)
    assert res_expired.skipped_by_cadence is False
    assert res_expired.record_count == 1
    assert client.get_json.call_count == 1

    # 3. Full mode ignores TTL even when fresh manifest exists -> fetch HTTP
    client.get_json.reset_mock()
    monkeypatch.setenv("TRANSPARENCIA_API_KEY", "dummy-cgu-key")
    s_full = PipelineSettings.from_runtime(
        config_dir="config/apis",
        overrides={
            "catalog": "workspace",
            "start_date": "08/02/2025",
            "end_date": "15/02/2025",
            "load_mode": "full",
            "entities": "ibge_municipios",
            "run_id": "test-run-e10-full",
        },
    )
    clear_registered_secrets()
    ext_full = IBGEMunicipiosExtractor(s_full.api_configs["ibge_municipios"], s_full, client)
    res_full = ext_full.run(tmp_path)
    assert res_full.skipped_by_cadence is False
    assert res_full.record_count == 1
    assert client.get_json.call_count == 1
