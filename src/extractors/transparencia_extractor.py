"""Extractors for Portal da Transparência (CGU): Convênios and Emendas Parlamentares."""

from __future__ import annotations

from datetime import date, timedelta

from src.extractors.base import BaseExtractor, ExtractionRequest


def build_monthly_windows(
    start_date: date,
    end_date: date,
    *,
    max_days: int = 31,
) -> list[tuple[date, date]]:
    """Split [start_date, end_date] into contiguous windows of at most max_days days."""
    if start_date > end_date:
        raise ValueError(f"start_date ({start_date}) cannot be after end_date ({end_date})")
    if max_days < 1:
        raise ValueError("max_days must be >= 1")

    windows: list[tuple[date, date]] = []
    cursor = start_date
    step = timedelta(days=max_days - 1)
    while cursor <= end_date:
        window_end = min(cursor + step, end_date)
        windows.append((cursor, window_end))
        cursor = window_end + timedelta(days=1)
    return windows


class TransparenciaConveniosExtractor(BaseExtractor):
    """Extract CGU Convênios using 31-day date windows and page_number pagination."""

    def build_requests(self) -> list[ExtractionRequest]:
        windows = build_monthly_windows(
            self.settings.start_date,
            self.settings.end_date,
            max_days=30,
        )
        url = self.config.full_url()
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


class EmendasExtractor(BaseExtractor):
    """Extract CGU Emendas Parlamentares partitioned by calendar year."""

    def build_requests(self) -> list[ExtractionRequest]:
        url = self.config.full_url()
        requests_list: list[ExtractionRequest] = []
        for year in range(self.settings.start_date.year, self.settings.end_date.year + 1):
            params = dict(self.config.default_query_params)
            params["ano"] = year
            requests_list.append(
                ExtractionRequest(
                    url=url,
                    params=params,
                    chunk_label=f"ano={year}",
                )
            )
        return requests_list
