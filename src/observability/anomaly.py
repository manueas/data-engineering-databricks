"""Volume anomaly detection comparing current row counts against 7-run moving average."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from src.core.logger import get_logger


@dataclass(frozen=True)
class AnomalyResult:
    """Result of evaluating a dataset volume against its recent baseline."""

    layer: str
    entity: str
    current_rows: int
    baseline_avg_rows: float | None
    volume_delta_pct: float | None
    severity: str
    is_anomaly: bool
    message: str


class VolumeAnomalyDetector:
    """Detect zero-row drops, >50% drops, and >300% spikes vs. last 7 runs."""

    def __init__(
        self,
        *,
        window_size: int = 7,
        drop_threshold_pct: float = -50.0,
        spike_threshold_pct: float = 300.0,
    ) -> None:
        self._window_size = window_size
        self._drop_threshold_pct = drop_threshold_pct
        self._spike_threshold_pct = spike_threshold_pct
        self._logger = get_logger(__name__)

    def evaluate(
        self,
        *,
        layer: str,
        entity: str,
        current_rows: int,
        historical_rows: Sequence[int],
    ) -> AnomalyResult:
        """Evaluate current_rows against the moving average of up to window_size prior runs."""
        recent = [int(v) for v in historical_rows[-self._window_size :] if v is not None]
        baseline = round(sum(recent) / len(recent), 2) if recent else None

        if current_rows <= 0:
            result = AnomalyResult(
                layer=layer,
                entity=entity,
                current_rows=current_rows,
                baseline_avg_rows=baseline,
                volume_delta_pct=-100.0 if baseline and baseline > 0 else None,
                severity="CRITICAL",
                is_anomaly=True,
                message=f"Zero rows produced for {layer}.{entity}",
            )
            self._logger.error(result.message, extra={"anomaly": result.__dict__})
            return result

        if baseline is None or baseline <= 0:
            return AnomalyResult(
                layer=layer,
                entity=entity,
                current_rows=current_rows,
                baseline_avg_rows=baseline,
                volume_delta_pct=0.0,
                severity="OK",
                is_anomaly=False,
                message=f"No positive historical baseline yet for {layer}.{entity}",
            )

        delta_pct = round(((current_rows - baseline) / baseline) * 100.0, 2)
        if delta_pct < self._drop_threshold_pct or delta_pct > self._spike_threshold_pct:
            result = AnomalyResult(
                layer=layer,
                entity=entity,
                current_rows=current_rows,
                baseline_avg_rows=baseline,
                volume_delta_pct=delta_pct,
                severity="WARNING",
                is_anomaly=True,
                message=(
                    f"Volume anomaly for {layer}.{entity}: {current_rows} rows "
                    f"({delta_pct:+.2f}% vs 7-run avg {baseline})"
                ),
            )
            self._logger.warning(result.message, extra={"anomaly": result.__dict__})
            return result

        return AnomalyResult(
            layer=layer,
            entity=entity,
            current_rows=current_rows,
            baseline_avg_rows=baseline,
            volume_delta_pct=delta_pct,
            severity="OK",
            is_anomaly=False,
            message=f"Volume within expected range for {layer}.{entity}",
        )
