"""Unit tests for RateLimiter, HTTPStatusPolicy, CircuitBreaker, PayloadGuard, and HTTP client."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock

import pytest
import requests
from src.core.exceptions import (
    APIAuthError,
    APICircuitOpenError,
    APIError,
    APIInvalidPayloadError,
    APIRedirectError,
    APIRequestError,
    APIUnexpectedStatusError,
)
from src.core.http_client import (
    APITelemetryStats,
    CircuitBreaker,
    PayloadGuard,
    ResilientHTTPClient,
)
from src.core.http_policy import HTTPStatusAction, HTTPStatusPolicy, parse_retry_after
from src.core.rate_limiter import RateLimiter


class FakeClock:
    """Deterministic monotonic clock for fast RateLimiter and CircuitBreaker tests."""

    def __init__(self, initial: float = 100.0) -> None:
        self.now = initial
        self.sleeps: list[float] = []

    def time(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


def _mock_response(
    status_code: int,
    content: bytes = b"[]",
    headers: dict[str, str] | None = None,
) -> MagicMock:
    resp = MagicMock(spec=requests.Response)
    resp.status_code = status_code
    resp.content = content
    resp.headers = headers or {"Content-Type": "application/json"}
    return resp


def test_rate_limiter_spaces_calls_and_throttles() -> None:
    clock = FakeClock()
    limiter = RateLimiter(60, time_fn=clock.time, sleep_fn=clock.sleep)

    assert limiter.acquire() == 0.0
    wait = limiter.acquire()
    assert wait == pytest.approx(1.0)
    limiter.throttle(5.0)
    assert limiter.acquire() == pytest.approx(5.0)
    with pytest.raises(ValueError):
        RateLimiter(0)


@pytest.mark.parametrize(
    ("code", "allow_404", "expected_action", "expected_retryable", "expected_unmapped"),
    [
        (200, False, HTTPStatusAction.SUCCESS, False, False),
        (201, False, HTTPStatusAction.SUCCESS, False, False),
        (204, False, HTTPStatusAction.EMPTY_SUCCESS, False, False),
        (304, False, HTTPStatusAction.EMPTY_SUCCESS, False, False),
        (206, False, HTTPStatusAction.RETRY, True, False),
        (202, False, HTTPStatusAction.SUCCESS, False, True),
        (299, False, HTTPStatusAction.SUCCESS, False, True),
        (302, False, HTTPStatusAction.FAIL_FAST_REDIRECT, False, False),
        (401, False, HTTPStatusAction.FAIL_FAST_AUTH, False, False),
        (403, False, HTTPStatusAction.FAIL_FAST_AUTH, False, False),
        (408, False, HTTPStatusAction.RETRY, True, False),
        (429, False, HTTPStatusAction.RETRY, True, False),
        (404, True, HTTPStatusAction.EMPTY_SUCCESS, False, False),
        (404, False, HTTPStatusAction.FAIL_FAST_CLIENT, False, False),
        (422, False, HTTPStatusAction.FAIL_FAST_CLIENT, False, False),
        (418, False, HTTPStatusAction.FAIL_FAST_UNEXPECTED, False, True),
        (499, False, HTTPStatusAction.FAIL_FAST_UNEXPECTED, False, True),
        (500, False, HTTPStatusAction.RETRY, True, False),
        (524, False, HTTPStatusAction.RETRY, True, False),
        (501, False, HTTPStatusAction.FAIL_FAST_CLIENT, False, False),
        (540, False, HTTPStatusAction.RETRY, True, True),
        (0, False, HTTPStatusAction.FAIL_FAST_UNEXPECTED, False, True),
        (999, False, HTTPStatusAction.FAIL_FAST_UNEXPECTED, False, True),
    ],
)
def test_http_status_policy_catch_all(
    code: int,
    allow_404: bool,
    expected_action: HTTPStatusAction,
    expected_retryable: bool,
    expected_unmapped: bool,
) -> None:
    decision = HTTPStatusPolicy.evaluate(code, allow_404_empty=allow_404)
    assert decision.action == expected_action
    assert decision.retryable is expected_retryable
    assert decision.is_unmapped is expected_unmapped


def test_parse_retry_after_seconds_and_http_date() -> None:
    assert parse_retry_after("12") == 12.0
    now = datetime(2026, 12, 12, 12, 0, 0, tzinfo=UTC)
    future = (now + timedelta(seconds=30)).strftime("%a, %d %b %Y %H:%M:%S GMT")
    assert parse_retry_after(future, now=now) == pytest.approx(30.0)
    assert parse_retry_after("invalid-date", now=now) is None
    assert parse_retry_after(None) is None


def test_circuit_breaker_transitions() -> None:
    clock = FakeClock()
    cb = CircuitBreaker(failure_threshold=2, cooldown_seconds=10.0, time_fn=clock.time)
    host = "api.portaldatransparencia.gov.br"

    assert cb.allow_request(host)
    assert cb.record_failure(host) is False
    assert cb.record_failure(host) is True
    assert cb.state_for(host) == "OPEN"
    assert cb.allow_request(host) is False

    clock.now += 10.0
    assert cb.state_for(host) == "HALF_OPEN"
    assert cb.allow_request(host) is True

    cb.record_success(host)
    assert cb.state_for(host) == "CLOSED"


def test_payload_guard_handles_bom_latin1_html_and_invalid_json() -> None:
    bom_json = '\ufeff[{"id": 1}]'.encode()
    assert PayloadGuard.parse_json(bom_json, expected_root_type="list") == [{"id": 1}]

    latin1_json = '[{"nome": "São Paulo"}]'.encode("latin-1")
    parsed_latin1 = PayloadGuard.parse_json(latin1_json, expected_root_type="list")
    assert parsed_latin1 == [{"nome": "São Paulo"}]

    assert PayloadGuard.parse_json(b"", expected_root_type="list") == []
    assert PayloadGuard.parse_json(b"null", expected_root_type="dict") == {}

    with pytest.raises(APIInvalidPayloadError) as html_exc:
        PayloadGuard.parse_json(b"<!DOCTYPE html><html>WAF</html>", content_type="text/html")
    assert html_exc.value.retryable is True

    with pytest.raises(APIInvalidPayloadError):
        PayloadGuard.parse_json(b"[NaN]")

    with pytest.raises(APIInvalidPayloadError):
        PayloadGuard.parse_json(b'{"error": "bad query"}', expected_root_type="list")

    with pytest.raises(APIInvalidPayloadError):
        PayloadGuard.parse_json(b'{"status": 503}', expected_root_type="dict")

    with pytest.raises(APIInvalidPayloadError):
        PayloadGuard.parse_json(b'{"ok": true}', expected_root_type="list")


def test_resilient_http_client_retries_429_and_tracks_telemetry() -> None:
    clock = FakeClock()
    session = MagicMock(spec=requests.Session)
    session.get.side_effect = [
        _mock_response(429, headers={"Retry-After": "2"}),
        _mock_response(200, content=b'[{"id": 42}]'),
    ]
    limiter = RateLimiter(600, time_fn=clock.time, sleep_fn=clock.sleep)
    client = ResilientHTTPClient(
        rate_limiter=limiter,
        session=session,
        time_fn=clock.time,
        sleep_fn=clock.sleep,
    )
    telemetry = APITelemetryStats()
    data = client.get_json("https://api.example.gov.br/items", max_retries=2, telemetry=telemetry)

    assert data == [{"id": 42}]
    assert telemetry.total_requests == 2
    assert telemetry.retry_count == 1
    assert telemetry.http_429_count == 1
    assert telemetry.max_latency_ms >= 0.0


def test_resilient_http_client_fail_fast_errors_and_circuit_open() -> None:
    clock = FakeClock()
    session = MagicMock(spec=requests.Session)
    breaker = CircuitBreaker(failure_threshold=2, cooldown_seconds=30.0, time_fn=clock.time)
    client = ResilientHTTPClient(
        circuit_breaker=breaker,
        session=session,
        time_fn=clock.time,
        sleep_fn=clock.sleep,
    )

    session.get.return_value = _mock_response(401)
    with pytest.raises(APIAuthError):
        client.get_json("https://api.example.gov.br/secure", max_retries=3)

    session.get.return_value = _mock_response(302)
    with pytest.raises(APIRedirectError):
        client.get_json("https://api.example.gov.br/redir", max_retries=2)

    session.get.return_value = _mock_response(400)
    with pytest.raises(APIRequestError):
        client.get_json("https://api.example.gov.br/bad", max_retries=2)

    session.get.return_value = _mock_response(418)
    with pytest.raises(APIUnexpectedStatusError) as unmapped_exc:
        client.get_json("https://api.example.gov.br/teapot", max_retries=2)
    assert unmapped_exc.value.category == "4xx_unmapped"

    session.get.side_effect = requests.ConnectTimeout("timed out")
    with pytest.raises(APIError):
        client.get_json("https://api.example.gov.br/down", max_retries=1)

    with pytest.raises(APICircuitOpenError):
        client.get_json("https://api.example.gov.br/down")


def test_preflight_check_success_and_failure() -> None:
    session = MagicMock(spec=requests.Session)
    client = ResilientHTTPClient(session=session)
    assert client.preflight_check("https://api.example.gov.br") is True

    session.head.side_effect = requests.ConnectionError("egress blocked")
    assert client.preflight_check("https://api.example.gov.br") is False
