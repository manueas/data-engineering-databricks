"""Deterministic catch-all HTTP status policy for mapped, unmapped, and exotic codes."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from enum import StrEnum


class HTTPStatusAction(StrEnum):
    """Action determined by HTTPStatusPolicy for any numeric HTTP status code."""

    SUCCESS = "SUCCESS"
    EMPTY_SUCCESS = "EMPTY_SUCCESS"
    RETRY = "RETRY"
    FAIL_FAST_AUTH = "FAIL_FAST_AUTH"
    FAIL_FAST_CLIENT = "FAIL_FAST_CLIENT"
    FAIL_FAST_REDIRECT = "FAIL_FAST_REDIRECT"
    FAIL_FAST_UNEXPECTED = "FAIL_FAST_UNEXPECTED"


@dataclass(frozen=True)
class HTTPPolicyDecision:
    """Immutable policy decision with classification, retryability, and log level."""

    status_code: int
    action: HTTPStatusAction
    category: str
    retryable: bool
    log_level: str
    reason: str
    is_unmapped: bool = False


_EMPTY_SUCCESS_CODES = frozenset({204, 205, 304})
_SUCCESS_2XX_CODES = frozenset({200, 201})
_AUTH_ERROR_CODES = frozenset({401, 403})
_RETRY_4XX_CODES = frozenset({408, 425, 429})
_FAIL_FAST_4XX_CODES = frozenset({400, 404, 405, 406, 410, 413, 414, 415, 422, 451})
_FAIL_FAST_5XX_CODES = frozenset({501, 505})
_RETRY_5XX_CODES = frozenset({500, 502, 503, 504, 507, 509, *range(520, 531), 598, 599})


def parse_retry_after(header_value: str | None, *, now: datetime | None = None) -> float | None:
    """Parse Retry-After header supporting integer seconds and RFC 7231 HTTP-date."""
    if not header_value:
        return None
    raw = header_value.strip()
    if raw.isdigit():
        return max(0.0, float(raw))
    try:
        target = parsedate_to_datetime(raw)
        if target.tzinfo is None:
            target = target.replace(tzinfo=UTC)
        ref = now or datetime.now(UTC)
        return max(0.0, (target - ref).total_seconds())
    except (TypeError, ValueError):
        return None


class HTTPStatusPolicy:
    """Evaluate any numeric HTTP status code deterministically without undefined states."""

    @staticmethod
    def evaluate(status_code: int, *, allow_404_empty: bool = False) -> HTTPPolicyDecision:
        """Map an HTTP status code to an explicit action, retry flag, and audit category."""
        if status_code < 100 or status_code >= 600:
            return HTTPPolicyDecision(
                status_code=status_code,
                action=HTTPStatusAction.FAIL_FAST_UNEXPECTED,
                category="non_standard",
                retryable=False,
                log_level="ERROR",
                reason=f"Exotic non-standard HTTP status code: {status_code}",
                is_unmapped=True,
            )

        if status_code in _SUCCESS_2XX_CODES:
            return HTTPPolicyDecision(
                status_code=status_code,
                action=HTTPStatusAction.SUCCESS,
                category="2xx_ok",
                retryable=False,
                log_level="INFO",
                reason="Standard 2xx success",
            )

        if status_code in _EMPTY_SUCCESS_CODES:
            return HTTPPolicyDecision(
                status_code=status_code,
                action=HTTPStatusAction.EMPTY_SUCCESS,
                category="empty_success",
                retryable=False,
                log_level="INFO",
                reason="Empty/not-modified success response",
            )

        if status_code == 206:
            return HTTPPolicyDecision(
                status_code=status_code,
                action=HTTPStatusAction.RETRY,
                category="206_partial_content",
                retryable=True,
                log_level="WARNING",
                reason="Partial content (206) treated as retryable truncation",
            )

        if 200 <= status_code < 300:
            return HTTPPolicyDecision(
                status_code=status_code,
                action=HTTPStatusAction.SUCCESS,
                category="2xx_unmapped",
                retryable=False,
                log_level="WARNING",
                reason=f"Unmapped 2xx status {status_code}; attempting defensive JSON parse",
                is_unmapped=True,
            )

        if 300 <= status_code < 400:
            return HTTPPolicyDecision(
                status_code=status_code,
                action=HTTPStatusAction.FAIL_FAST_REDIRECT,
                category="3xx_redirect",
                retryable=False,
                log_level="ERROR",
                reason=f"Blocked redirect ({status_code}) to prevent loops or credential leak",
            )

        if status_code in _AUTH_ERROR_CODES:
            return HTTPPolicyDecision(
                status_code=status_code,
                action=HTTPStatusAction.FAIL_FAST_AUTH,
                category="4xx_auth",
                retryable=False,
                log_level="ERROR",
                reason="Authentication/authorization failure; no retry",
            )

        if status_code in _RETRY_4XX_CODES:
            return HTTPPolicyDecision(
                status_code=status_code,
                action=HTTPStatusAction.RETRY,
                category="4xx_retryable",
                retryable=True,
                log_level="WARNING",
                reason="Transient client/rate-limit status; retry with backoff",
            )

        if status_code == 404 and allow_404_empty:
            return HTTPPolicyDecision(
                status_code=status_code,
                action=HTTPStatusAction.EMPTY_SUCCESS,
                category="404_allowed_empty",
                retryable=False,
                log_level="INFO",
                reason="404 treated as empty dataset per endpoint configuration",
            )

        if status_code in _FAIL_FAST_4XX_CODES:
            return HTTPPolicyDecision(
                status_code=status_code,
                action=HTTPStatusAction.FAIL_FAST_CLIENT,
                category="4xx_client",
                retryable=False,
                log_level="ERROR",
                reason="Permanent 4xx client error; no retry",
            )

        if 400 <= status_code < 500:
            return HTTPPolicyDecision(
                status_code=status_code,
                action=HTTPStatusAction.FAIL_FAST_UNEXPECTED,
                category="4xx_unmapped",
                retryable=False,
                log_level="ERROR",
                reason=f"Unmapped 4xx status {status_code}; failing fast",
                is_unmapped=True,
            )

        if status_code in _FAIL_FAST_5XX_CODES:
            return HTTPPolicyDecision(
                status_code=status_code,
                action=HTTPStatusAction.FAIL_FAST_CLIENT,
                category="5xx_not_implemented",
                retryable=False,
                log_level="ERROR",
                reason="Permanent 5xx server capability error; no retry",
            )

        if status_code in _RETRY_5XX_CODES:
            return HTTPPolicyDecision(
                status_code=status_code,
                action=HTTPStatusAction.RETRY,
                category="5xx_transient",
                retryable=True,
                log_level="WARNING",
                reason="Transient 5xx server/CDN error; retry with backoff",
            )

        return HTTPPolicyDecision(
            status_code=status_code,
            action=HTTPStatusAction.RETRY,
            category="5xx_unmapped",
            retryable=True,
            log_level="WARNING",
            reason=f"Unmapped 5xx status {status_code}; limited retry with circuit breaker",
            is_unmapped=True,
        )
