"""Typed exception hierarchy for pipeline configuration, HTTP ingestion, and quality."""

from typing import Any


class PipelineError(Exception):
    """Base exception for all pipeline domain errors."""

    def __init__(self, message: str, *, details: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.details = details or {}


class ConfigValidationError(PipelineError):
    """Raised when configuration files, widgets, or secrets fail validation."""


class SQLIdentifierError(ConfigValidationError):
    """Raised when a Unity Catalog identifier fails anti-SQL-injection validation."""


class APIError(PipelineError):
    """Base exception for external API and HTTP transport failures."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        url: str | None = None,
        retryable: bool = False,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message, details=details)
        self.status_code = status_code
        self.url = url
        self.retryable = retryable


class APIAuthError(APIError):
    """Raised on authentication/authorization failures (401/403); never retried."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        url: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(
            message,
            status_code=status_code,
            url=url,
            retryable=False,
            details=details,
        )


class APIRequestError(APIError):
    """Raised on non-retryable client request errors (400/404/422)."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        url: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(
            message,
            status_code=status_code,
            url=url,
            retryable=False,
            details=details,
        )


class APIRedirectError(APIError):
    """Raised on blocked redirects, redirect loops, or cross-host credential risk."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        url: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(
            message,
            status_code=status_code,
            url=url,
            retryable=False,
            details=details,
        )


class APIInvalidPayloadError(APIError):
    """Raised when an HTTP 2xx response contains HTML, corrupt JSON, or wrong root type."""


class APIPaginationLoopError(APIError):
    """Raised when consecutive API pages produce identical SHA-256 content hashes."""


class APICircuitOpenError(APIError):
    """Raised when a host circuit breaker is OPEN and rejects calls fast."""


class APIUnexpectedStatusError(APIError):
    """Raised by the HTTP catch-all policy for unmapped or exotic status codes."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int,
        category: str,
        retryable: bool = False,
        url: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(
            message,
            status_code=status_code,
            url=url,
            retryable=retryable,
            details=details,
        )
        self.category = category


class DataQualityError(PipelineError):
    """Raised when a Fail-Fast Quality Gate or WAP check fails."""


class ObservabilityError(PipelineError):
    """Raised on unrecoverable telemetry serialization errors."""


class StorageError(PipelineError):
    """Raised when Delta/Landing/SQL storage operations fail."""
