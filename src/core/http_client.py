"""Resilient HTTP client with CircuitBreaker, PayloadGuard, RateLimiter, and telemetry."""

from __future__ import annotations

import json
import secrets
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from threading import Lock
from typing import Any
from urllib.parse import urlparse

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
from src.core.http_policy import HTTPStatusAction, HTTPStatusPolicy, parse_retry_after
from src.core.logger import get_logger, redact_text
from src.core.rate_limiter import RateLimiter

_ERROR_KEYS = frozenset({"error", "erro", "mensagem", "fault"})


def _jitter_factor() -> float:
    """Return a cryptographic random jitter factor in [0.800, 1.200]."""
    return 0.8 + (secrets.randbelow(401) / 1000.0)


@dataclass
class APITelemetryStats:
    """Mutable per-entity HTTP telemetry counters aggregated during ingestion."""

    total_requests: int = 0
    retry_count: int = 0
    http_429_count: int = 0
    http_5xx_count: int = 0
    unmapped_status_codes: list[int] = field(default_factory=list)
    circuit_breaker_opened: bool = False
    latencies_ms: list[float] = field(default_factory=list)

    @property
    def avg_latency_ms(self) -> float:
        """Return average request latency in milliseconds."""
        if not self.latencies_ms:
            return 0.0
        return round(sum(self.latencies_ms) / len(self.latencies_ms), 2)

    @property
    def max_latency_ms(self) -> float:
        """Return maximum observed request latency in milliseconds."""
        if not self.latencies_ms:
            return 0.0
        return round(max(self.latencies_ms), 2)


class CircuitBreaker:
    """Per-host circuit breaker preventing prolonged stalls during API outages."""

    def __init__(
        self,
        *,
        failure_threshold: int = 5,
        cooldown_seconds: float = 60.0,
        time_fn: Callable[[], float] = time.monotonic,
    ) -> None:
        self._failure_threshold = failure_threshold
        self._cooldown_seconds = cooldown_seconds
        self._time_fn = time_fn
        self._lock = Lock()
        self._state: dict[str, str] = {}
        self._failures: dict[str, int] = {}
        self._opened_at: dict[str, float] = {}

    def state_for(self, host: str) -> str:
        """Return current circuit state (CLOSED, OPEN, or HALF_OPEN) for a host."""
        with self._lock:
            state = self._state.get(host, "CLOSED")
            if state == "OPEN":
                elapsed = self._time_fn() - self._opened_at.get(host, 0.0)
                if elapsed >= self._cooldown_seconds:
                    self._state[host] = "HALF_OPEN"
                    return "HALF_OPEN"
            return state

    def allow_request(self, host: str) -> bool:
        """Return True if a request to host is permitted right now."""
        return self.state_for(host) != "OPEN"

    def record_success(self, host: str) -> None:
        """Reset failure counters and close the circuit for host."""
        with self._lock:
            self._failures[host] = 0
            self._state[host] = "CLOSED"

    def record_failure(self, host: str) -> bool:
        """Increment failure count for host and return True if circuit just opened."""
        with self._lock:
            count = self._failures.get(host, 0) + 1
            self._failures[host] = count
            if count >= self._failure_threshold or self._state.get(host) == "HALF_OPEN":
                was_open = self._state.get(host) == "OPEN"
                self._state[host] = "OPEN"
                self._opened_at[host] = self._time_fn()
                return not was_open
            return False


class PayloadGuard:
    """Validate and decode HTTP 2xx bodies against HTML, BOM, NaN, and schema drift."""

    @staticmethod
    def _reject_non_standard_json_constant(token: str) -> None:
        raise APIInvalidPayloadError(
            f"Non-standard JSON constant {token!r} is not allowed",
            retryable=False,
        )

    @classmethod
    def parse_json(
        cls,
        raw_bytes: bytes,
        *,
        expected_root_type: str = "list",
        content_type: str = "",
        url: str | None = None,
    ) -> Any:
        """Decode bytes (UTF-8 BOM / latin-1 fallback) and validate JSON contract."""
        if not raw_bytes or not raw_bytes.strip():
            return [] if expected_root_type == "list" else {}

        try:
            text = raw_bytes.decode("utf-8-sig")
        except UnicodeDecodeError:
            text = raw_bytes.decode("latin-1")

        stripped = text.lstrip()
        lower_prefix = stripped[:32].lower()
        if (
            "text/html" in content_type.lower()
            or lower_prefix.startswith("<!doctype")
            or lower_prefix.startswith("<html")
            or lower_prefix.startswith("<head")
        ):
            raise APIInvalidPayloadError(
                "Received HTML/WAF page with 2xx status instead of JSON",
                status_code=200,
                url=url,
                retryable=True,
            )

        if stripped.lower() == "null":
            return [] if expected_root_type == "list" else {}

        try:
            parsed = json.loads(
                stripped,
                parse_constant=cls._reject_non_standard_json_constant,
            )
        except APIInvalidPayloadError:
            raise
        except json.JSONDecodeError as exc:
            raise APIInvalidPayloadError(
                f"Malformed JSON payload: {exc}",
                status_code=200,
                url=url,
                retryable=False,
            ) from exc

        if isinstance(parsed, dict):
            lower_keys = {str(k).lower(): k for k in parsed}
            matched_err = next((lower_keys[k] for k in _ERROR_KEYS if k in lower_keys), None)
            if matched_err is not None and parsed[matched_err]:
                raise APIInvalidPayloadError(
                    f"Embedded API error payload in 200 response ({matched_err})",
                    status_code=200,
                    url=url,
                    retryable=False,
                    details={"error_key": matched_err},
                )
            embedded_status = parsed.get("status")
            if isinstance(embedded_status, int) and embedded_status >= 400:
                raise APIInvalidPayloadError(
                    f"Embedded error status {embedded_status} inside 200 JSON payload",
                    status_code=embedded_status,
                    url=url,
                    retryable=embedded_status >= 500,
                )

        if expected_root_type == "list" and not isinstance(parsed, list):
            raise APIInvalidPayloadError(
                f"Expected JSON list root, got {type(parsed).__name__}",
                status_code=200,
                url=url,
                retryable=False,
            )
        if expected_root_type == "dict" and not isinstance(parsed, dict):
            raise APIInvalidPayloadError(
                f"Expected JSON dict root, got {type(parsed).__name__}",
                status_code=200,
                url=url,
                retryable=False,
            )
        return parsed


class ResilientHTTPClient:
    """HTTP client with rate limiting, catch-all status policy, retries, and circuit breaker."""

    def __init__(
        self,
        *,
        rate_limiter: RateLimiter | None = None,
        circuit_breaker: CircuitBreaker | None = None,
        session: requests.Session | None = None,
        backoff_base: float = 1.0,
        backoff_cap: float = 30.0,
        time_fn: Callable[[], float] = time.monotonic,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self._rate_limiter = rate_limiter
        self._circuit_breaker = circuit_breaker or CircuitBreaker(time_fn=time_fn)
        self._session = session or requests.Session()
        self._backoff_base = backoff_base
        self._backoff_cap = backoff_cap
        self._time_fn = time_fn
        self._sleep_fn = sleep_fn
        self._logger = get_logger(__name__)

    def preflight_check(self, url: str, *, timeout: float = 5.0) -> bool:
        """Verify basic HTTPS connectivity (HEAD/GET) to fail fast on egress blocks."""
        try:
            self._session.head(url, timeout=timeout, allow_redirects=False)
            return True
        except requests.RequestException as exc:
            self._logger.error(
                "HTTPS preflight failed",
                extra={"url": redact_text(url), "error": str(exc)},
            )
            return False

    def _compute_backoff(self, attempt: int, retry_after: float | None = None) -> float:
        if retry_after is not None:
            return min(self._backoff_cap, max(0.0, retry_after))
        base_delay = min(self._backoff_cap, self._backoff_base * (2**attempt))
        return round(base_delay * _jitter_factor(), 3)

    def _raise_for_decision(
        self,
        decision_action: HTTPStatusAction,
        status_code: int,
        category: str,
        reason: str,
        url: str,
        *,
        retryable: bool,
    ) -> None:
        safe_url = redact_text(url)
        if decision_action == HTTPStatusAction.FAIL_FAST_AUTH:
            raise APIAuthError(reason, status_code=status_code, url=safe_url)
        if decision_action == HTTPStatusAction.FAIL_FAST_REDIRECT:
            raise APIRedirectError(reason, status_code=status_code, url=safe_url)
        if decision_action == HTTPStatusAction.FAIL_FAST_CLIENT:
            raise APIRequestError(reason, status_code=status_code, url=safe_url)
        raise APIUnexpectedStatusError(
            reason,
            status_code=status_code,
            category=category,
            retryable=retryable,
            url=safe_url,
        )

    def get_json(
        self,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        timeout: tuple[float, float] | float = (10.0, 30.0),
        max_retries: int = 3,
        allow_404_empty: bool = False,
        expected_root_type: str = "list",
        telemetry: APITelemetryStats | None = None,
    ) -> Any:
        """Execute a resilient GET request and return validated JSON."""
        host = urlparse(url).netloc or url
        stats = telemetry or APITelemetryStats()
        safe_url = redact_text(url)

        if not self._circuit_breaker.allow_request(host):
            raise APICircuitOpenError(
                f"Circuit breaker OPEN for host {host}",
                url=safe_url,
                retryable=False,
            )

        for attempt in range(max_retries + 1):
            if self._rate_limiter is not None:
                self._rate_limiter.acquire()

            stats.total_requests += 1
            started = self._time_fn()
            try:
                response = self._session.get(
                    url,
                    params=params,
                    headers=headers,
                    timeout=timeout,
                    allow_redirects=False,
                )
            except requests.RequestException as exc:
                stats.latencies_ms.append((self._time_fn() - started) * 1000.0)
                if self._circuit_breaker.record_failure(host):
                    stats.circuit_breaker_opened = True
                if attempt >= max_retries:
                    raise APIError(
                        f"Network error after {attempt + 1} attempts: {exc}",
                        url=safe_url,
                        retryable=True,
                    ) from exc
                stats.retry_count += 1
                self._sleep_fn(self._compute_backoff(attempt))
                continue

            stats.latencies_ms.append((self._time_fn() - started) * 1000.0)
            status = int(response.status_code)
            decision = HTTPStatusPolicy.evaluate(status, allow_404_empty=allow_404_empty)

            if decision.is_unmapped and status not in stats.unmapped_status_codes:
                stats.unmapped_status_codes.append(status)

            if status == 429:
                stats.http_429_count += 1
            elif 500 <= status < 600:
                stats.http_5xx_count += 1

            if decision.action == HTTPStatusAction.EMPTY_SUCCESS:
                self._circuit_breaker.record_success(host)
                return [] if expected_root_type == "list" else {}

            if decision.action == HTTPStatusAction.SUCCESS:
                try:
                    parsed = PayloadGuard.parse_json(
                        response.content,
                        expected_root_type=expected_root_type,
                        content_type=response.headers.get("Content-Type", ""),
                        url=safe_url,
                    )
                except APIInvalidPayloadError as exc:
                    if exc.retryable and attempt < max_retries:
                        stats.retry_count += 1
                        self._sleep_fn(self._compute_backoff(attempt))
                        continue
                    raise
                self._circuit_breaker.record_success(host)
                return parsed

            if decision.action == HTTPStatusAction.RETRY:
                retry_after = parse_retry_after(response.headers.get("Retry-After"))
                if status == 429 and self._rate_limiter is not None and retry_after:
                    self._rate_limiter.throttle(retry_after)
                if status >= 500 and self._circuit_breaker.record_failure(host):
                    stats.circuit_breaker_opened = True

                if attempt >= max_retries:
                    if decision.is_unmapped:
                        raise APIUnexpectedStatusError(
                            decision.reason,
                            status_code=status,
                            category=decision.category,
                            retryable=True,
                            url=safe_url,
                        )
                    raise APIError(
                        f"Exhausted retries ({max_retries}) on HTTP {status}: {decision.reason}",
                        status_code=status,
                        url=safe_url,
                        retryable=True,
                    )
                stats.retry_count += 1
                self._sleep_fn(self._compute_backoff(attempt, retry_after=retry_after))
                continue

            self._raise_for_decision(
                decision.action,
                status,
                decision.category,
                decision.reason,
                url,
                retryable=decision.retryable,
            )

        raise APIError("Unexpected retry loop termination", url=safe_url)
