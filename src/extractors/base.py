"""Template Method base extractor with anti-loop hashing, atomic manifest, and stale fallback."""

from __future__ import annotations

import hashlib
import json
import shutil
from abc import ABC, abstractmethod
from dataclasses import asdict, dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from src.config.api_config_loader import APISourceConfig
from src.config.settings import PipelineSettings
from src.core.exceptions import APIError, APIPaginationLoopError
from src.core.http_client import APITelemetryStats, ResilientHTTPClient
from src.core.logger import get_logger


@dataclass(frozen=True)
class ExtractionRequest:
    """Single HTTP extraction unit (e.g., one monthly window or one 12-period chunk)."""

    url: str
    params: dict[str, Any] = field(default_factory=dict)
    chunk_label: str = "default"


@dataclass(frozen=True)
class ExtractionResult:
    """Summary returned by BaseExtractor.run() for downstream gates and ops telemetry."""

    entity: str
    run_id: str
    output_dir: str
    manifest_path: str
    data_path: str
    record_count: int
    pages_fetched: int
    is_truncated: bool
    is_stale_fallback: bool
    loop_detected: bool
    telemetry: dict[str, Any]
    skipped_by_cadence: bool = False


def find_latest_valid_snapshot(
    entity_root: Path,
    *,
    exclude_dir: Path | None = None,
) -> Path | None:
    """Locate the most recent valid _manifest.json + data.json partition."""
    if not entity_root.is_dir():
        return None
    candidates = sorted(entity_root.glob("ano=*/mes=*/dia=*/_manifest.json"), reverse=True)
    for manifest_file in candidates:
        part_dir = manifest_file.parent
        if exclude_dir is not None and part_dir.resolve() == exclude_dir.resolve():
            continue
        data_file = part_dir / "data.json"
        if not data_file.is_file():
            continue
        try:
            manifest = json.loads(manifest_file.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if int(manifest.get("record_count", 0)) > 0:
            return part_dir
    return None


def find_fresh_manifest(
    entity_root: Path,
    reference_date: date,
    cadence_days: int,
) -> Path | None:
    """Return the latest valid Landing partition dir within cadence_days of reference_date."""
    if cadence_days <= 0 or not entity_root.is_dir():
        return None
    candidates = sorted(entity_root.glob("ano=*/mes=*/dia=*/_manifest.json"), reverse=True)
    for manifest_file in candidates:
        part_dir = manifest_file.parent
        if not (part_dir / "data.json").is_file():
            continue
        try:
            manifest = json.loads(manifest_file.read_text(encoding="utf-8"))
            ext_raw = manifest.get("extraction_date")
            if int(manifest.get("record_count", 0)) <= 0 or not ext_raw:
                continue
            ext_date = date.fromisoformat(str(ext_raw))
        except (OSError, json.JSONDecodeError, ValueError):
            continue
        age_days = (reference_date - ext_date).days
        if 0 <= age_days < cadence_days:
            return part_dir
    return None


def compute_payload_sha256(payload: Any) -> str:
    """Compute a deterministic SHA-256 hash of JSON-serializable records."""
    canonical = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _atomic_write_text(target: Path, content: str) -> None:
    """Write text to a temporary file and atomically replace target."""
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target.with_name(f".{target.name}.tmp")
    tmp_path.write_text(content, encoding="utf-8")
    tmp_path.replace(target)


class BaseExtractor(ABC):
    """Abstract Template Method extractor for paginated and chunked REST APIs."""

    def __init__(
        self,
        config: APISourceConfig,
        settings: PipelineSettings,
        http_client: ResilientHTTPClient,
        *,
        fail_on_pagination_loop: bool = False,
    ) -> None:
        self.config = config
        self.settings = settings
        self.http_client = http_client
        self.fail_on_pagination_loop = fail_on_pagination_loop
        self.logger = get_logger(f"{__name__}.{config.entity}", run_id=settings.run_id)

    @abstractmethod
    def build_requests(self) -> list[ExtractionRequest]:
        """Build the ordered list of windowed/chunked API requests for this run."""

    def extract_records(self, payload: Any) -> list[dict[str, Any]]:
        """Extract normalized list of dict records from a parsed JSON response."""
        if isinstance(payload, list):
            return [item for item in payload if isinstance(item, dict)]
        if isinstance(payload, dict):
            return [payload]
        return []

    def validate_payload(self, records: list[dict[str, Any]]) -> None:
        """Hook for concrete extractors to assert domain-specific payload invariants."""
        if not all(isinstance(item, dict) for item in records):
            raise TypeError(f"All extracted records for {self.config.entity} must be dicts")

    def should_continue_pagination(
        self,
        request: ExtractionRequest,
        page_index: int,
        page_records: list[dict[str, Any]],
    ) -> bool:
        """Determine whether pagination should advance to page_index + 1."""
        if not page_records:
            return False
        if self.config.pagination_type == "none":
            return False
        if self.config.pagination_type == "odata_skip":
            default_top = self.config.default_query_params.get("$top", 1000)
            top = int(request.params.get("$top", default_top))
            return len(page_records) >= top
        return True

    def next_page_params(
        self,
        request: ExtractionRequest,
        page_index: int,
        base_params: dict[str, Any],
    ) -> dict[str, Any]:
        """Build query parameters for the given 0-based page_index."""
        params = dict(base_params)
        if self.config.pagination_type == "page_number" and self.config.page_param:
            params[self.config.page_param] = page_index + 1
        elif self.config.pagination_type == "odata_skip" and self.config.page_param:
            top = int(params.get("$top", self.config.default_query_params.get("$top", 1000)))
            params[self.config.page_param] = page_index * top
        return params

    def _resolve_output_dir(self, output_base_dir: Path | str | None) -> Path:
        if output_base_dir is None:
            return Path(self.settings.landing_entity_path(self.config.entity))
        ref = self.settings.end_date
        return (
            Path(output_base_dir)
            / self.config.entity
            / f"ano={ref.year:04d}"
            / f"mes={ref.month:02d}"
            / f"dia={ref.day:02d}"
        )

    def _find_latest_stale_snapshot(self, entity_root: Path, current_dir: Path) -> Path | None:
        """Locate the most recent valid _manifest.json + data.json partition for fallback."""
        return find_latest_valid_snapshot(entity_root, exclude_dir=current_dir)

    def _write_atomic_landing(
        self,
        output_dir: Path,
        records: list[dict[str, Any]],
        *,
        pages_fetched: int,
        is_truncated: bool,
        is_stale_fallback: bool,
        loop_detected: bool,
        telemetry: APITelemetryStats,
        fallback_source: str | None = None,
    ) -> ExtractionResult:
        data_path = output_dir / "data.json"
        manifest_path = output_dir / "_manifest.json"
        serialized_data = json.dumps(records, ensure_ascii=False)
        _atomic_write_text(data_path, serialized_data)

        telemetry_summary = {
            "total_requests": telemetry.total_requests,
            "retry_count": telemetry.retry_count,
            "http_429_count": telemetry.http_429_count,
            "http_5xx_count": telemetry.http_5xx_count,
            "unmapped_status_codes": list(telemetry.unmapped_status_codes),
            "circuit_breaker_opened": telemetry.circuit_breaker_opened,
            "avg_latency_ms": telemetry.avg_latency_ms,
            "max_latency_ms": telemetry.max_latency_ms,
        }
        manifest_payload = {
            "run_id": self.settings.run_id,
            "entity": self.config.entity,
            "domain": self.config.domain,
            "extraction_date": self.settings.end_date.isoformat(),
            "record_count": len(records),
            "pages_fetched": pages_fetched,
            "is_truncated": is_truncated,
            "is_stale_fallback": is_stale_fallback,
            "loop_detected": loop_detected,
            "fallback_source": fallback_source,
            "sha256_data": hashlib.sha256(serialized_data.encode("utf-8")).hexdigest(),
            "telemetry": telemetry_summary,
            "created_at_utc": datetime.now(UTC).isoformat(),
        }
        manifest_json = json.dumps(manifest_payload, indent=2, ensure_ascii=False)
        _atomic_write_text(manifest_path, manifest_json)

        return ExtractionResult(
            entity=self.config.entity,
            run_id=self.settings.run_id,
            output_dir=str(output_dir),
            manifest_path=str(manifest_path),
            data_path=str(data_path),
            record_count=len(records),
            pages_fetched=pages_fetched,
            is_truncated=is_truncated,
            is_stale_fallback=is_stale_fallback,
            loop_detected=loop_detected,
            telemetry=telemetry_summary,
        )

    def _try_stale_fallback(
        self,
        output_dir: Path,
        telemetry: APITelemetryStats,
        exc: Exception,
    ) -> ExtractionResult:
        entity_root = output_dir.parents[2]
        stale_dir = self._find_latest_stale_snapshot(entity_root, output_dir)
        if stale_dir is None:
            raise exc

        stale_data = json.loads((stale_dir / "data.json").read_text(encoding="utf-8"))
        self.logger.warning(
            f"Using stale landing fallback for {self.config.entity} from {stale_dir}",
            extra={"entity": self.config.entity, "fallback_source": str(stale_dir)},
        )
        output_dir.mkdir(parents=True, exist_ok=True)
        shutil.copy2(stale_dir / "data.json", output_dir / "data.json")
        return self._write_atomic_landing(
            output_dir,
            stale_data,
            pages_fetched=0,
            is_truncated=False,
            is_stale_fallback=True,
            loop_detected=False,
            telemetry=telemetry,
            fallback_source=str(stale_dir),
        )

    def run(self, output_base_dir: Path | str | None = None) -> ExtractionResult:
        """Execute preflight, paginated/chunked extraction, validation, and atomic Landing write."""
        output_dir = self._resolve_output_dir(output_base_dir)
        telemetry = APITelemetryStats()

        if self.settings.load_mode == "incremental" and self.config.refresh_cadence_days > 0:
            entity_root = output_dir.parents[2]
            fresh_dir = find_fresh_manifest(
                entity_root, self.settings.end_date, self.config.refresh_cadence_days
            )
            if fresh_dir is not None and fresh_dir.resolve() != output_dir.resolve():
                self.logger.info(
                    f"Skipping {self.config.entity} extraction "
                    f"(refresh_cadence_days={self.config.refresh_cadence_days})",
                    extra={"entity": self.config.entity, "fresh_dir": str(fresh_dir)},
                )
                return ExtractionResult(
                    entity=self.config.entity,
                    run_id=self.settings.run_id,
                    output_dir=str(fresh_dir),
                    manifest_path=str(fresh_dir / "_manifest.json"),
                    data_path=str(fresh_dir / "data.json"),
                    record_count=0,
                    pages_fetched=0,
                    is_truncated=False,
                    is_stale_fallback=False,
                    loop_detected=False,
                    skipped_by_cadence=True,
                    telemetry={
                        "total_requests": 0,
                        "retry_count": 0,
                        "http_429_count": 0,
                        "http_5xx_count": 0,
                        "unmapped_status_codes": [],
                        "circuit_breaker_opened": False,
                        "avg_latency_ms": 0.0,
                        "max_latency_ms": 0.0,
                    },
                )

        headers = self.config.build_headers()

        try:
            if not self.http_client.preflight_check(self.config.base_url):
                raise APIError(
                    f"HTTPS preflight failed for {self.config.base_url}",
                    url=self.config.base_url,
                    retryable=True,
                )

            all_records: list[dict[str, Any]] = []
            pages_fetched = 0
            is_truncated = False
            loop_detected = False

            for req in self.build_requests():
                prev_hash: str | None = None
                for page_idx in range(self.config.max_pages):
                    params = self.next_page_params(req, page_idx, req.params)
                    payload = self.http_client.get_json(
                        req.url,
                        params=params,
                        headers=headers,
                        timeout=self.config.timeout_seconds,
                        max_retries=self.config.max_retries,
                        allow_404_empty=self.config.allow_404_empty,
                        expected_root_type=self.config.expected_root_type,
                        telemetry=telemetry,
                    )
                    page_records = self.extract_records(payload)
                    pages_fetched += 1

                    if not page_records:
                        break

                    page_hash = compute_payload_sha256(page_records)
                    if prev_hash is not None and page_hash == prev_hash:
                        loop_detected = True
                        self.logger.warning(
                            f"Pagination loop detected for {self.config.entity} "
                            f"({req.chunk_label})",
                            extra={"page_index": page_idx, "page_hash": page_hash},
                        )
                        if self.fail_on_pagination_loop:
                            raise APIPaginationLoopError(
                                f"Duplicate page hash detected at page {page_idx}",
                                url=req.url,
                            )
                        break
                    prev_hash = page_hash

                    all_records.extend(page_records)

                    if not self.should_continue_pagination(req, page_idx, page_records):
                        break

                    if page_idx + 1 >= self.config.max_pages:
                        is_truncated = True
                        self.logger.warning(
                            f"Reached max_pages={self.config.max_pages} for {self.config.entity}",
                            extra={"chunk": req.chunk_label},
                        )

            self.validate_payload(all_records)
            return self._write_atomic_landing(
                output_dir,
                all_records,
                pages_fetched=pages_fetched,
                is_truncated=is_truncated,
                is_stale_fallback=False,
                loop_detected=loop_detected,
                telemetry=telemetry,
            )
        except APIError as exc:
            if self.config.allow_stale_fallback:
                return self._try_stale_fallback(output_dir, telemetry, exc)
            raise


def summarize_result(result: ExtractionResult) -> dict[str, Any]:
    """Convert ExtractionResult to a plain dict for Databricks taskValues/logging."""
    return asdict(result)
