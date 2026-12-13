"""Unity Catalog metadata commenter for Gold tables and columns."""

from __future__ import annotations

from typing import Any

from src.config.settings import PipelineSettings, validate_sql_identifier
from src.quality.rules import validate_table_fqn

GOLD_CATALOG_COMMENTS: dict[str, dict[str, Any]] = {
    "dim_tempo": {
        "table": "Dimensão calendário diária para análise temporal de convênios e emendas.",
        "columns": {
            "sk_tempo": "Chave substituta no formato inteiro yyyyMMdd.",
            "data_calendario": "Data civil de referência (DATE).",
            "ano_mes": "Competência mensal no formato yyyy-MM.",
        },
    },
    "dim_geografia": {
        "table": (
            "Dimensão geográfica IBGE (municípios, UFs agregadas e membros especiais BR/EX/RG/NI)."
        ),
        "columns": {
            "sk_geografia": "Chave substituta geográfica única.",
            "sigla_uf": "Sigla da Unidade Federativa ou código especial (BR, EX, RG, NI).",
            "populacao_uf_censo_2022": "População residente da UF segundo Censo IBGE 2022.",
            "tipo_entidade_geografica": (
                "Classificação do registro: MUNICIPIO, UF_AGREGADA ou ESPECIAL."
            ),
        },
    },
    "dim_orgao": {
        "table": "Dimensão de órgãos federais concedentes de convênios.",
        "columns": {
            "sk_orgao": "Chave substituta do órgão concedente.",
            "codigo_orgao": "Código SIAFI/Transparência do órgão.",
            "nome_orgao_maximo": "Nome do órgão superior vinculador.",
        },
    },
    "dim_macro_mensal": {
        "table": (
            "Indicadores macroeconômicos mensais por UF (PTAX, IPCA regional/fallback e Focus)."
        ),
        "columns": {
            "sk_macro_mensal": "Chave composta ano_mes_sigla_uf.",
            "ptax_media_mensal": "Média mensal da taxa de câmbio PTAX venda (BRL/USD).",
            "ipca_mensal_pct": (
                "Variação percentual mensal do IPCA (regional ou fallback nacional)."
            ),
            "origem_ipca": "Origem da taxa de IPCA aplicada (REGIONAL_UF ou NACIONAL_FALLBACK).",
            "desvio_focus_ipca_pp": "Diferença em p.p. entre o IPCA realizado e a mediana Focus.",
        },
    },
    "fct_convenios": {
        "table": (
            "Fato de convênios federais enriquecida com câmbio USD, "
            "erosão IPCA e alertas de execução."
        ),
        "columns": {
            "id_convenio": "Identificador único do convênio no Portal da Transparência.",
            "valor_global_brl": "Valor global pactuado em Reais.",
            "valor_liberado_brl": "Valor efetivamente liberado em Reais.",
            "valor_real_deflacionado_brl": "Valor liberado deflacionado pelo IPCA mensal.",
            "alerta_execucao_parada": "Indica convênio em execução há >180 dias sem liberação.",
        },
    },
    "fct_emendas": {
        "table": (
            "Fato de emendas parlamentares com taxas de execução orçamentária e restos a pagar."
        ),
        "columns": {
            "codigo_emenda": "Código identificador único da emenda parlamentar.",
            "valor_empenhado_brl": "Valor empenhado em Reais.",
            "valor_pago_brl": "Valor pago em Reais.",
            "pct_pagamento_sobre_empenho": "Percentual pago em relação ao total empenhado.",
        },
    },
    "mart_equidade_regional_uf": {
        "table": (
            "Data Mart executivo de investimento público federal consolidado e per capita por UF."
        ),
        "columns": {
            "investimento_total_brl": "Soma de convênios liberados e emendas pagas na UF.",
            "investimento_per_capita_brl": (
                "Investimento federal total dividido pela população Censo 2022."
            ),
            "participacao_nacional_pct": (
                "Participação percentual da UF no investimento total nacional."
            ),
        },
    },
    "mart_gargalos_execucao_orgao": {
        "table": "Data Mart de gargalos operacionais e valores retidos por órgão concedente.",
        "columns": {
            "qtd_alertas_parados": "Quantidade de convênios em execução com alerta de paralisação.",
            "valor_retido_brl": "Diferença entre valor global pactuado e valor liberado.",
            "rank_gargalo_valor_retido": "Ranking de órgãos com maior volume financeiro retido.",
        },
    },
    "mart_convenios_vs_emendas_funcao": {
        "table": (
            "Data Mart comparativo sem fan-out no grão (sigla_uf, ano, tema_funcao) via FULL "
            "OUTER JOIN entre emendas e convênios (mapeados por Ministério -> Função)."
        ),
        "columns": {
            "nome_regiao": (
                "Região geográfica da UF ou abrangência (Nacional/Exterior/Não Informada)."
            ),
            "tipo_escopo_geografico": (
                "Classificação de escopo: UF, NACIONAL, EXTERIOR, REGIONAL ou NAO_INFORMADO."
            ),
            "tema_funcao": (
                "Função orçamentária normalizada (emendas nativa; convênios por Ministério)."
            ),
            "total_global_convenios_brl": (
                "Valor global alocado em convênios (aditivo sem fan-out)."
            ),
            "total_liberado_convenios_brl": ("Valor liberado em convênios (aditivo sem fan-out)."),
            "ratio_emendas_sobre_convenios": (
                "Razão entre valor pago em emendas e convênios liberados."
            ),
            "desvio_focus_medio_pp": (
                "Desvio médio entre IPCA realizado e expectativa Focus no ano/UF."
            ),
        },
    },
}


class CatalogCommenter:
    """Apply COMMENT ON TABLE and ALTER COLUMN COMMENT statements in Unity Catalog."""

    def __init__(self, spark: Any, settings: PipelineSettings) -> None:
        self._spark = spark
        self._settings = settings

    def apply_comments(
        self,
        *,
        schema: str | None = None,
        table_names: list[str] | None = None,
    ) -> int:
        """Apply table and column descriptions for Gold tables. Returns SQL count executed."""
        target_schema = schema or self._settings.schema_gold
        targets = table_names or list(GOLD_CATALOG_COMMENTS)
        executed = 0

        for table in targets:
            spec = GOLD_CATALOG_COMMENTS.get(table)
            if spec is None:
                raise ValueError(f"No catalog comments defined for '{table}'")
            table_fqn = validate_table_fqn(self._settings.fqn(target_schema, table))
            table_comment = str(spec["table"]).replace("'", "''")
            self._spark.sql(f"COMMENT ON TABLE {table_fqn} IS '{table_comment}'")
            executed += 1

            for col_name, col_comment in spec.get("columns", {}).items():
                safe_col = validate_sql_identifier(col_name, label="column")
                safe_comment = str(col_comment).replace("'", "''")
                self._spark.sql(
                    f"ALTER TABLE {table_fqn} ALTER COLUMN {safe_col} COMMENT '{safe_comment}'"
                )
                executed += 1
        return executed
