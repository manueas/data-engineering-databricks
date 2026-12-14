"""Extractors for IBGE APIs: Municípios, População (Censo 2022), and IPCA Regional."""

from __future__ import annotations

from datetime import date, timedelta
from itertools import groupby

from src.extractors.base import BaseExtractor, ExtractionRequest


def build_year_month_periods(start_date: date, end_date: date) -> list[str]:
    """Generate inclusive YYYYMM period strings covering [start_date, end_date]."""
    if start_date > end_date:
        raise ValueError(f"start_date ({start_date}) cannot be after end_date ({end_date})")

    periods: list[str] = []
    year, month = start_date.year, start_date.month
    while (year, month) <= (end_date.year, end_date.month):
        periods.append(f"{year:04d}{month:02d}")
        if month == 12:
            year += 1
            month = 1
        else:
            month += 1
    return periods


def chunk_periods(periods: list[str], *, chunk_size: int = 12) -> list[str]:
    """Group YYYYMM period strings into pipe-delimited chunks for IBGE SIDRA limits."""
    if chunk_size < 1:
        raise ValueError("chunk_size must be >= 1")
    return ["|".join(periods[idx : idx + chunk_size]) for idx in range(0, len(periods), chunk_size)]


class IBGEMunicipiosExtractor(BaseExtractor):
    """Extract full Brazilian municipality hierarchy from IBGE Localidades API."""

    def build_requests(self) -> list[ExtractionRequest]:
        return [
            ExtractionRequest(
                url=self.config.full_url(),
                params=dict(self.config.default_query_params),
                chunk_label="municipios_snapshot",
            )
        ]


class IBGEPopulacaoExtractor(BaseExtractor):
    """Extract Censo 2022 state population from IBGE SIDRA Table 4714."""

    def build_requests(self) -> list[ExtractionRequest]:
        return [
            ExtractionRequest(
                url=self.config.full_url(),
                params=dict(self.config.default_query_params),
                chunk_label="censo_2022_uf",
            )
        ]


def select_ipca_aggregate(yyyymm: str) -> str:
    """Route YYYYMM to the corresponding IBGE SIDRA IPCA aggregate table."""
    if yyyymm <= "201112":
        return "2938"
    if yyyymm <= "201912":
        return "1419"
    return "7060"


class IBGEIpcaExtractor(BaseExtractor):
    """Extract monthly regional IPCA across SIDRA tables (2938/1419/7060) in 12-period chunks."""

    def build_requests(self) -> list[ExtractionRequest]:
        effective_start = self.settings.start_date
        if (
            self.settings.load_mode == "incremental"
            and (self.settings.end_date - self.settings.start_date).days < 45
        ):
            # Capture monthly IBGE releases (~10-15th of next month) on short daily runs.
            prev_month = self.settings.end_date.replace(day=1) - timedelta(days=35)
            effective_start = min(effective_start, prev_month.replace(day=1))

        periods = build_year_month_periods(effective_start, self.settings.end_date)
        requests_list: list[ExtractionRequest] = []
        for aggregate, group in groupby(periods, key=select_ipca_aggregate):
            for chunk in chunk_periods(list(group), chunk_size=12):
                requests_list.append(
                    ExtractionRequest(
                        url=self.config.full_url(aggregate=aggregate, periods=chunk),
                        params=dict(self.config.default_query_params),
                        chunk_label=f"agg={aggregate}:{chunk}",
                    )
                )
        return requests_list
