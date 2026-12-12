"""Step-level telemetry context manager for pipeline observability."""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from typing import Any

from src.core.logger import get_logger


@dataclass
class StepTracker:
    """Mutable accumulator populated inside ObservabilityContext.track_step()."""

    rows_in: int = 0
    rows_out: int = 0
    rows_quarantined: int = 0
    merge_inserted: int = 0
    merge_updated: int = 0
    volume_delta_pct: float | None = None
    data_freshness_hours: float | None = None
    delta_version: int | None = None


@dataclass(frozen=True)
class StepMetric:
    """Immutable row matching the ops.layer_step_metrics Delta table schema."""

    run_id: str
    layer: str
    entity: str
    rows_in: int
    rows_out: int
    rows_quarantined: int
    merge_inserted: int
    merge_updated: int
    volume_delta_pct: float | None
    data_freshness_hours: float | None
    duration_ms: float
    status: str
    recorded_at_utc: str
    delta_version: int | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize metric to a dictionary ready for Spark DataFrame ingestion."""
        return asdict(self)


@dataclass
class ObservabilityContext:
    """Collects step execution metrics and correlates them under a single run_id."""

    run_id: str
    catalog: str = "workspace"
    steps: list[StepMetric] = field(default_factory=list)
    _logger: Any = field(default_factory=lambda: get_logger(__name__), repr=False)

    @contextmanager
    def track_step(
        self,
        layer: str,
        entity: str,
        *,
        time_fn: Callable[[], float] = time.monotonic,
    ) -> Iterator[StepTracker]:
        """Measure duration and capture row/merge metrics for a pipeline step."""
        tracker = StepTracker()
        started = time_fn()
        status = "SUCCESS"
        try:
            yield tracker
        except Exception:
            status = "FAILED"
            raise
        finally:
            duration_ms = round(max(0.0, (time_fn() - started) * 1000.0), 2)
            metric = StepMetric(
                run_id=self.run_id,
                layer=layer,
                entity=entity,
                rows_in=tracker.rows_in,
                rows_out=tracker.rows_out,
                rows_quarantined=tracker.rows_quarantined,
                merge_inserted=tracker.merge_inserted,
                merge_updated=tracker.merge_updated,
                volume_delta_pct=tracker.volume_delta_pct,
                data_freshness_hours=tracker.data_freshness_hours,
                duration_ms=duration_ms,
                status=status,
                recorded_at_utc=datetime.now(UTC).isoformat(),
                delta_version=tracker.delta_version,
            )
            self.steps.append(metric)
            log_fn = self._logger.info if status == "SUCCESS" else self._logger.error
            log_fn(
                f"Step {layer}.{entity} finished with status={status}",
                extra={"step": metric.to_dict()},
            )
