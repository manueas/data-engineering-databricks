"""Extractors for Banco Central do Brasil (BCB): SGS Série 1 (PTAX) and Olinda Focus."""

from __future__ import annotations

from datetime import date
from typing import Any

from src.extractors.base import BaseExtractor, ExtractionRequest


def build_yearly_windows(start_date: date, end_date: date) -> list[tuple[date, date]]:
    """Split [start_date, end_date] into calendar-year windows for BCB SGS limits."""
    if start_date > end_date:
        raise ValueError(f"start_date ({start_date}) cannot be after end_date ({end_date})")

    windows: list[tuple[date, date]] = []
    for year in range(start_date.year, end_date.year + 1):
        win_start = max(start_date, date(year, 1, 1))
        win_end = min(end_date, date(year, 12, 31))
        windows.append((win_start, win_end))
    return windows


class BCBPTAXExtractor(BaseExtractor):
    """Extract daily USD/BRL PTAX series (SGS Série 1) split by calendar year."""

    def build_requests(self) -> list[ExtractionRequest]:
        url = self.config.full_url()
        windows = build_yearly_windows(self.settings.start_date, self.settings.end_date)
        requests_list: list[ExtractionRequest] = []
        for win_start, win_end in windows:
            params = dict(self.config.default_query_params)
            params["dataInicial"] = win_start.strftime("%d/%m/%Y")
            params["dataFinal"] = win_end.strftime("%d/%m/%Y")
            requests_list.append(
                ExtractionRequest(
                    url=url,
                    params=params,
                    chunk_label=f"{win_start.isoformat()}..{win_end.isoformat()}",
                )
            )
        return requests_list


class BCBFocusExtractor(BaseExtractor):
    """Extract IPCA market expectations from BCB Olinda OData API ($top/$skip)."""

    def build_requests(self) -> list[ExtractionRequest]:
        return [
            ExtractionRequest(
                url=self.config.full_url(),
                params=dict(self.config.default_query_params),
                chunk_label="olinda_focus_ipca",
            )
        ]

    def extract_records(self, payload: Any) -> list[dict[str, Any]]:
        """Unwrap OData envelope {'@odata.context': ..., 'value': [...]}."""
        if isinstance(payload, dict) and isinstance(payload.get("value"), list):
            return [item for item in payload["value"] if isinstance(item, dict)]
        return super().extract_records(payload)
