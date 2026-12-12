"""Structured JSON logger with run_id correlation and automatic secret redaction."""

from __future__ import annotations

import contextvars
import json
import logging
import re
import sys
from datetime import UTC, datetime
from threading import Lock
from typing import Any

_REDACTED = "***REDACTED***"
_RUN_ID_VAR: contextvars.ContextVar[str] = contextvars.ContextVar("run_id", default="local")
_REGISTERED_SECRETS: set[str] = set()
_SECRETS_LOCK = Lock()

# Redact common auth headers, query params, and bearer tokens even if logged raw.
_SECRET_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(
        r"(?i)(chave-api-dados|api[_-]?key|token|secret|password|authorization)"
        r"(\s*[:=]\s*['\"]?)([^'\"\s,&}]+)"
    ),
    re.compile(r"(?i)(Bearer\s+)([A-Za-z0-9\-._~+/]+=*)"),
)


def set_run_id(run_id: str) -> None:
    """Bind the current pipeline run_id to the async/thread logging context."""
    _RUN_ID_VAR.set(run_id or "local")


def get_run_id() -> str:
    """Return the active run_id from the logging context."""
    return _RUN_ID_VAR.get()


def register_secret(secret_value: str | None) -> None:
    """Register a runtime secret so it is always masked in log output."""
    if secret_value and len(secret_value.strip()) >= 4:
        with _SECRETS_LOCK:
            _REGISTERED_SECRETS.add(secret_value.strip())


def clear_registered_secrets() -> None:
    """Clear registered secrets (intended for isolated unit tests)."""
    with _SECRETS_LOCK:
        _REGISTERED_SECRETS.clear()


def redact_text(text: str) -> str:
    """Mask known secret values and credential patterns in a string."""
    masked = text
    with _SECRETS_LOCK:
        secrets_snapshot = tuple(_REGISTERED_SECRETS)
    for secret in secrets_snapshot:
        if secret in masked:
            masked = masked.replace(secret, _REDACTED)
    for pattern in _SECRET_PATTERNS:
        repl = rf"\1{_REDACTED}" if pattern.groups == 2 else rf"\1\2{_REDACTED}"
        masked = pattern.sub(repl, masked)
    return masked


def redact_mapping(data: Any) -> Any:
    """Recursively redact sensitive keys and string values inside dicts/lists."""
    if isinstance(data, str):
        return redact_text(data)
    if isinstance(data, list):
        return [redact_mapping(item) for item in data]
    if isinstance(data, tuple):
        return [redact_mapping(item) for item in data]
    if isinstance(data, dict):
        sensitive_keys = {
            "chave-api-dados",
            "api_key",
            "transparencia_api_key",
            "token",
            "secret",
            "password",
            "authorization",
        }
        cleaned: dict[str, Any] = {}
        for k, v in data.items():
            if str(k).lower() in sensitive_keys:
                cleaned[str(k)] = _REDACTED
            else:
                cleaned[str(k)] = redact_mapping(v)
        return cleaned
    return data


class JsonFormatter(logging.Formatter):
    """Format log records as single-line JSON with run_id and redacted payloads."""

    _STANDARD_ATTRS = frozenset(logging.LogRecord("", 0, "", 0, "", (), None).__dict__.keys())

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.now(UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "run_id": getattr(record, "run_id", None) or get_run_id(),
            "message": redact_text(record.getMessage()),
        }
        extras = {
            k: redact_mapping(v)
            for k, v in record.__dict__.items()
            if k not in self._STANDARD_ATTRS and k != "run_id" and not k.startswith("_")
        }
        if extras:
            payload["context"] = extras
        if record.exc_info:
            payload["exception"] = redact_text(self.formatException(record.exc_info))
        return json.dumps(payload, ensure_ascii=False, default=str)


def get_logger(
    name: str,
    *,
    level: int = logging.INFO,
    run_id: str | None = None,
) -> logging.Logger:
    """Return a logger configured with JsonFormatter and stdout handler."""
    if run_id:
        set_run_id(run_id)
    logger = logging.getLogger(name)
    logger.setLevel(level)
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(JsonFormatter())
        logger.addHandler(handler)
        logger.propagate = False
    return logger
