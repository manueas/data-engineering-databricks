"""Declarative JSON loader and validator for external API source configurations."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from src.core.exceptions import ConfigValidationError
from src.core.logger import register_secret

_VALID_PAGINATION_TYPES = frozenset({"page_number", "odata_skip", "none"})
_VALID_CHUNK_STRATEGIES = frozenset({"monthly", "periods_12", "yearly", "none"})
_VALID_ROOT_TYPES = frozenset({"list", "dict"})
_VALID_AUTH_TYPES = frozenset({"none", "header_secret"})


@dataclass(frozen=True)
class APISourceConfig:
    """Immutable configuration contract for a single external API entity."""

    entity: str
    domain: str
    base_url: str
    endpoint: str
    pagination_type: str = "none"
    page_param: str | None = None
    default_query_params: dict[str, Any] = field(default_factory=dict)
    chunk_strategy: str = "none"
    rate_limit_per_min: int = 60
    timeout_seconds: tuple[float, float] = (10.0, 30.0)
    max_retries: int = 3
    max_pages: int = 100
    refresh_cadence_days: int = 0
    allow_stale_fallback: bool = False
    allow_404_empty: bool = False
    expected_root_type: str = "list"
    auth_type: str = "none"
    auth_header: str | None = None
    api_key: str | None = field(default=None, repr=False)

    def full_url(self, **path_params: str) -> str:
        """Build the full HTTPS URL, substituting any path template placeholders."""
        if path_params:
            resolved = dict(path_params)
            if "{aggregate}" in self.endpoint and "aggregate" not in resolved:
                resolved["aggregate"] = "7060"
            endpoint = self.endpoint.format(**resolved)
        else:
            endpoint = self.endpoint
        return f"{self.base_url.rstrip('/')}/{endpoint.lstrip('/')}"

    def build_headers(self) -> dict[str, str]:
        """Build default HTTP headers including auth secret when configured."""
        headers = {"Accept": "application/json"}
        if self.auth_type == "header_secret" and self.auth_header and self.api_key:
            headers[self.auth_header] = self.api_key
        return headers


def _resolve_domain_secret(
    domain_cfg: dict[str, Any],
    *,
    dbutils: Any = None,
    env_fallback: bool = True,
) -> str | None:
    """Resolve domain secret via dbutils.secrets.get, with env fallback only for local tests."""
    auth_type = str(domain_cfg.get("auth_type", "none"))
    if auth_type not in _VALID_AUTH_TYPES:
        raise ConfigValidationError(f"Unsupported auth_type: {auth_type!r}")
    if auth_type == "none":
        return None

    scope = domain_cfg.get("secret_scope")
    key = domain_cfg.get("secret_key")
    if not scope or not key:
        raise ConfigValidationError("header_secret auth requires 'secret_scope' and 'secret_key'")

    secret_val: str | None = None
    if dbutils is not None:
        secret_val = dbutils.secrets.get(scope=str(scope), key=str(key))
    elif env_fallback:
        secret_val = os.getenv(str(key))

    if secret_val:
        register_secret(secret_val)
    return secret_val


def _parse_timeout(raw_timeout: Any, entity: str) -> tuple[float, float]:
    """Validate and normalize timeout_seconds into a (connect, read) float tuple."""
    if isinstance(raw_timeout, int | float) and raw_timeout > 0:
        return (float(raw_timeout), float(raw_timeout))
    if (
        isinstance(raw_timeout, list | tuple)
        and len(raw_timeout) == 2
        and all(isinstance(v, int | float) and v > 0 for v in raw_timeout)
    ):
        return (float(raw_timeout[0]), float(raw_timeout[1]))
    raise ConfigValidationError(f"Invalid timeout_seconds for entity '{entity}': {raw_timeout!r}")


def _validate_entity_config(
    entity: str,
    domain: str,
    raw: dict[str, Any],
    *,
    auth_type: str,
    auth_header: str | None,
    api_key: str | None,
    max_pages_override: int | None,
) -> APISourceConfig:
    """Validate a single entity block from JSON and return an APISourceConfig."""
    base_url = str(raw.get("base_url", "")).strip()
    endpoint = str(raw.get("endpoint", "")).strip()
    if not base_url.startswith("https://") or not endpoint:
        raise ConfigValidationError(
            f"Entity '{entity}' must define an HTTPS base_url and non-empty endpoint"
        )

    pagination_type = str(raw.get("pagination_type", "none"))
    if pagination_type not in _VALID_PAGINATION_TYPES:
        raise ConfigValidationError(f"Invalid pagination_type for '{entity}': {pagination_type!r}")

    chunk_strategy = str(raw.get("chunk_strategy", "none"))
    if chunk_strategy not in _VALID_CHUNK_STRATEGIES:
        raise ConfigValidationError(f"Invalid chunk_strategy for '{entity}': {chunk_strategy!r}")

    expected_root_type = str(raw.get("expected_root_type", "list"))
    if expected_root_type not in _VALID_ROOT_TYPES:
        raise ConfigValidationError(
            f"Invalid expected_root_type for '{entity}': {expected_root_type!r}"
        )

    rate_limit = int(raw.get("rate_limit_per_min", 60))
    max_retries = int(raw.get("max_retries", 3))
    default_max_pages = raw.get("max_pages", 100)
    max_pages = int(max_pages_override if max_pages_override is not None else default_max_pages)
    refresh_cadence_days = int(raw.get("refresh_cadence_days", 0))
    if rate_limit <= 0 or max_retries < 0 or max_pages < 1 or refresh_cadence_days < 0:
        raise ConfigValidationError(f"Invalid numeric limits in config for '{entity}'")

    return APISourceConfig(
        entity=entity,
        domain=domain,
        base_url=base_url,
        endpoint=endpoint,
        pagination_type=pagination_type,
        page_param=raw.get("page_param"),
        default_query_params=dict(raw.get("default_query_params") or {}),
        chunk_strategy=chunk_strategy,
        rate_limit_per_min=rate_limit,
        timeout_seconds=_parse_timeout(raw.get("timeout_seconds", [10, 30]), entity),
        max_retries=max_retries,
        max_pages=max_pages,
        refresh_cadence_days=refresh_cadence_days,
        allow_stale_fallback=bool(raw.get("allow_stale_fallback", False)),
        allow_404_empty=bool(raw.get("allow_404_empty", False)),
        expected_root_type=expected_root_type,
        auth_type=auth_type,
        auth_header=auth_header,
        api_key=api_key,
    )


def load_api_configs(
    config_dir: Path | str,
    *,
    max_pages_override: int | None = None,
    dbutils: Any = None,
    env_fallback: bool = True,
) -> dict[str, APISourceConfig]:
    """Load and validate all API JSON files under config_dir keyed by entity name."""
    directory = Path(config_dir)
    if not directory.is_dir():
        raise ConfigValidationError(f"API config directory not found: {directory}")

    json_files = sorted(directory.glob("*.json"))
    if not json_files:
        raise ConfigValidationError(f"No API JSON config files found in {directory}")

    configs: dict[str, APISourceConfig] = {}
    for file_path in json_files:
        try:
            payload = json.loads(file_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise ConfigValidationError(f"Failed to parse {file_path.name}: {exc}") from exc

        domain = str(payload.get("domain", "")).strip()
        entities = payload.get("entities")
        if not domain or not isinstance(entities, dict) or not entities:
            raise ConfigValidationError(f"Invalid API config structure in {file_path.name}")

        auth_type = str(payload.get("auth_type", "none"))
        auth_header = payload.get("auth_header")
        api_key = _resolve_domain_secret(payload, dbutils=dbutils, env_fallback=env_fallback)

        for entity_name, entity_raw in entities.items():
            if entity_name in configs:
                raise ConfigValidationError(f"Duplicate entity '{entity_name}' across JSON configs")
            configs[entity_name] = _validate_entity_config(
                entity_name,
                domain,
                entity_raw,
                auth_type=auth_type,
                auth_header=auth_header,
                api_key=api_key,
                max_pages_override=max_pages_override,
            )

    return configs
