"""Extractors for IBGE APIs: Municípios, População (Censo 2022), and IPCA Regional."""

from __future__ import annotations

from datetime import date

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


class IBGEIpcaExtractor(BaseExtractor):
    """Extract monthly regional IPCA (SIDRA Table 7060) in 12-period chunks."""

    def build_requests(self) -> list[ExtractionRequest]:
        periods = build_year_month_periods(self.settings.start_date, self.settings.end_date)
        chunks = chunk_periods(periods, chunk_size=12)
        return [
            ExtractionRequest(
                url=self.config.full_url(periods=chunk),
                params=dict(self.config.default_query_params),
                chunk_label=chunk,
            )
            for chunk in chunks
        ]
