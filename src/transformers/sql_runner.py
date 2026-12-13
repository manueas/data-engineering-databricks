"""Parameterized Spark SQL template loader and runner with SQL injection guards."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

from src.config.settings import PipelineSettings, validate_sql_identifier
from src.core.exceptions import ConfigValidationError, StorageError
from src.core.logger import get_logger

_LEGACY_PLACEHOLDER_RE = re.compile(r"\$\{([a-zA-Z_][a-zA-Z0-9_]*)\}")
_PARAM_MARKER_RE = re.compile(r":([a-zA-Z_][a-zA-Z0-9_]*)")
_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def split_sql_statements(sql_text: str) -> list[str]:
    """Split SQL text on top-level semicolons, ignoring strings and comments."""
    statements: list[str] = []
    current: list[str] = []
    in_single = False
    in_double = False
    i = 0
    length = len(sql_text)

    while i < length:
        ch = sql_text[i]
        nxt = sql_text[i + 1] if i + 1 < length else ""

        if not in_single and not in_double:
            if ch == "-" and nxt == "-":
                end = sql_text.find("\n", i)
                i = length if end == -1 else end + 1
                continue
            if ch == "/" and nxt == "*":
                end = sql_text.find("*/", i + 2)
                i = length if end == -1 else end + 2
                continue
            if ch == ";":
                stmt = "".join(current).strip()
                if stmt:
                    statements.append(stmt)
                current = []
                i += 1
                continue

        if ch == "'" and not in_double:
            in_single = not in_single
        elif ch == '"' and not in_single:
            in_double = not in_double

        current.append(ch)
        i += 1

    tail = "".join(current).strip()
    if tail:
        statements.append(tail)
    return statements


class SQLRunner:
    """Render and execute parameterized .sql templates safely on Spark SQL."""

    def __init__(
        self,
        spark: Any,
        settings: PipelineSettings,
        *,
        sql_root: Path | str = Path("sql"),
    ) -> None:
        self._spark = spark
        self._settings = settings
        self._sql_root = Path(sql_root)
        self._logger = get_logger(__name__, run_id=settings.run_id)

    def default_params(self) -> dict[str, str]:
        """Build validated template parameters from PipelineSettings."""
        return {
            "catalog": validate_sql_identifier(self._settings.catalog, label="catalog"),
            "schema_landing": validate_sql_identifier(
                self._settings.schema_landing, label="schema_landing"
            ),
            "schema_bronze": validate_sql_identifier(
                self._settings.schema_bronze, label="schema_bronze"
            ),
            "schema_silver": validate_sql_identifier(
                self._settings.schema_silver, label="schema_silver"
            ),
            "schema_gold": validate_sql_identifier(self._settings.schema_gold, label="schema_gold"),
            "schema_gold_staging": validate_sql_identifier(
                self._settings.schema_gold_staging, label="schema_gold_staging"
            ),
            "schema_ops": validate_sql_identifier(self._settings.schema_ops, label="schema_ops"),
            "run_date": self._settings.end_date.isoformat(),
        }

    def render_sql(
        self,
        sql_text: str,
        *,
        extra_params: dict[str, str] | None = None,
    ) -> str:
        """Substitute :param markers with validated single-quoted identifiers and dates."""
        params = self.default_params()
        if extra_params:
            for key, value in extra_params.items():
                if key.endswith("_date"):
                    if not _ISO_DATE_RE.match(value):
                        raise ConfigValidationError(
                            f"Invalid date parameter {key}: {value!r}; expected YYYY-MM-DD"
                        )
                    params[key] = value
                else:
                    params[key] = validate_sql_identifier(value, label=key)

        legacy = sorted(set(_LEGACY_PLACEHOLDER_RE.findall(sql_text)))
        if legacy:
            raise ConfigValidationError(
                f"Deprecated ${{param}} syntax is not allowed; migrate to :param: {legacy}"
            )

        out: list[str] = []
        unresolved: set[str] = set()
        in_single = False
        in_double = False
        i = 0
        length = len(sql_text)

        while i < length:
            ch = sql_text[i]
            nxt = sql_text[i + 1] if i + 1 < length else ""

            if not in_single and not in_double:
                if ch == "-" and nxt == "-":
                    end = sql_text.find("\n", i)
                    slice_end = length if end == -1 else end + 1
                    out.append(sql_text[i:slice_end])
                    i = slice_end
                    continue
                if ch == "/" and nxt == "*":
                    end = sql_text.find("*/", i + 2)
                    slice_end = length if end == -1 else end + 2
                    out.append(sql_text[i:slice_end])
                    i = slice_end
                    continue
                if ch == ":" and (
                    i == 0
                    or (
                        sql_text[i - 1] != ":"
                        and not sql_text[i - 1].isalnum()
                        and sql_text[i - 1] != "_"
                    )
                ):
                    match = _PARAM_MARKER_RE.match(sql_text, i)
                    if match:
                        name = match.group(1)
                        if name in params:
                            out.append(f"'{params[name]}'")
                        else:
                            unresolved.add(name)
                            out.append(match.group(0))
                        i = match.end()
                        continue

            if ch == "'" and not in_double:
                in_single = not in_single
            elif ch == '"' and not in_single:
                in_double = not in_double

            out.append(ch)
            i += 1

        if unresolved:
            raise ConfigValidationError(f"Unresolved SQL parameter markers: {sorted(unresolved)}")
        return "".join(out)

    def load_and_render(
        self,
        relative_path: Path | str,
        *,
        extra_params: dict[str, str] | None = None,
    ) -> str:
        """Read a .sql file relative to sql_root and render all placeholders."""
        path = self._sql_root / Path(relative_path)
        if not path.exists():
            raise ConfigValidationError(f"SQL template not found: {path}")
        return self.render_sql(path.read_text(encoding="utf-8"), extra_params=extra_params)

    def run_file(
        self,
        relative_path: Path | str,
        *,
        extra_params: dict[str, str] | None = None,
    ) -> list[Any]:
        """Render and execute all statements in a .sql file sequentially."""
        rendered = self.load_and_render(relative_path, extra_params=extra_params)
        statements = split_sql_statements(rendered)
        if not statements:
            raise ConfigValidationError(
                f"SQL template has no executable statements: {relative_path}"
            )

        results: list[Any] = []
        try:
            for stmt in statements:
                results.append(self._spark.sql(stmt))
        except Exception as exc:
            raise StorageError(f"Failed executing SQL file {relative_path}: {exc}") from exc

        self._logger.info(
            f"Executed SQL template {relative_path} ({len(statements)} statements)",
            extra={"sql_file": str(relative_path), "statement_count": len(statements)},
        )
        return results


SQLTransformer = SQLRunner
