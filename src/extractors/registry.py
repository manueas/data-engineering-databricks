"""Factory registry mapping entity names to concrete BaseExtractor subclasses."""

from __future__ import annotations

from src.config.settings import PipelineSettings
from src.core.http_client import ResilientHTTPClient
from src.extractors.base import BaseExtractor
from src.extractors.bcb_extractor import BCBFocusExtractor, BCBPTAXExtractor
from src.extractors.ibge_extractor import (
    IBGEIpcaExtractor,
    IBGEMunicipiosExtractor,
    IBGEPopulacaoExtractor,
)
from src.extractors.transparencia_extractor import (
    EmendasExtractor,
    TransparenciaConveniosExtractor,
)

EXTRACTOR_REGISTRY: dict[str, type[BaseExtractor]] = {
    "convenios": TransparenciaConveniosExtractor,
    "emendas": EmendasExtractor,
    "ibge_municipios": IBGEMunicipiosExtractor,
    "ibge_populacao": IBGEPopulacaoExtractor,
    "ibge_ipca": IBGEIpcaExtractor,
    "bcb_ptax": BCBPTAXExtractor,
    "bcb_focus": BCBFocusExtractor,
}


def build_extractor(
    entity: str,
    settings: PipelineSettings,
    http_client: ResilientHTTPClient,
) -> BaseExtractor:
    """Instantiate the concrete extractor registered for a given entity."""
    cls = EXTRACTOR_REGISTRY.get(entity)
    if cls is None:
        raise ValueError(f"No extractor registered for entity {entity!r}")
    config = settings.api_configs[entity]
    return cls(config=config, settings=settings, http_client=http_client)
