WITH geo_ufs AS (
    SELECT DISTINCT
        sigla_uf,
        nome_uf,
        sigla_regiao,
        nome_regiao,
        populacao_uf_censo_2022
    FROM IDENTIFIER(:catalog || '.' || :schema_gold_staging || '.dim_geografia')
    WHERE tipo_entidade_geografica IN ('UF_AGREGADA', 'ESPECIAL')
),
conv_uf AS (
    SELECT
        sigla_uf,
        COUNT(*) AS qtd_convenios,
        CAST(SUM(valor_global_brl) AS DECIMAL(18, 2)) AS total_convenios_brl,
        CAST(SUM(valor_liberado_brl) AS DECIMAL(18, 2)) AS total_liberado_convenios_brl,
        CAST(AVG(pct_execucao_financeira) AS DECIMAL(10, 2)) AS pct_execucao_media_convenios
    FROM IDENTIFIER(:catalog || '.' || :schema_gold_staging || '.fct_convenios')
    GROUP BY sigla_uf
),
emendas_uf AS (
    SELECT
        sigla_uf,
        COUNT(*) AS qtd_emendas,
        CAST(SUM(valor_empenhado_brl) AS DECIMAL(18, 2)) AS total_empenhado_emendas_brl,
        CAST(SUM(valor_pago_brl) AS DECIMAL(18, 2)) AS total_pago_emendas_brl
    FROM IDENTIFIER(:catalog || '.' || :schema_gold_staging || '.fct_emendas')
    GROUP BY sigla_uf
),
consolidado AS (
    SELECT
        g.sigla_uf,
        g.nome_uf,
        g.sigla_regiao,
        g.nome_regiao,
        g.populacao_uf_censo_2022,
        COALESCE(c.qtd_convenios, 0) AS qtd_convenios,
        COALESCE(c.total_convenios_brl, CAST(0.00 AS DECIMAL(18, 2))) AS total_convenios_brl,
        COALESCE(c.total_liberado_convenios_brl, CAST(0.00 AS DECIMAL(18, 2))) AS total_liberado_convenios_brl,
        COALESCE(c.pct_execucao_media_convenios, CAST(0.00 AS DECIMAL(10, 2))) AS pct_execucao_media_convenios,
        COALESCE(e.qtd_emendas, 0) AS qtd_emendas,
        COALESCE(e.total_empenhado_emendas_brl, CAST(0.00 AS DECIMAL(18, 2))) AS total_empenhado_emendas_brl,
        COALESCE(e.total_pago_emendas_brl, CAST(0.00 AS DECIMAL(18, 2))) AS total_pago_emendas_brl,
        CAST(
            COALESCE(c.total_liberado_convenios_brl, 0) + COALESCE(e.total_pago_emendas_brl, 0)
            AS DECIMAL(18, 2)
        ) AS investimento_total_brl
    FROM geo_ufs g
    LEFT JOIN conv_uf c ON g.sigla_uf = c.sigla_uf
    LEFT JOIN emendas_uf e ON g.sigla_uf = e.sigla_uf
)
SELECT
    *,
    CASE
        WHEN populacao_uf_censo_2022 IS NOT NULL AND populacao_uf_censo_2022 > 0
            THEN CAST(investimento_total_brl / populacao_uf_censo_2022 AS DECIMAL(18, 2))
        ELSE CAST(NULL AS DECIMAL(18, 2))
    END AS investimento_per_capita_brl,
    CASE
        WHEN SUM(investimento_total_brl) OVER () > 0
            THEN CAST((investimento_total_brl / SUM(investimento_total_brl) OVER ()) * 100 AS DECIMAL(10, 2))
        ELSE CAST(0.00 AS DECIMAL(10, 2))
    END AS participacao_nacional_pct,
    CURRENT_TIMESTAMP() AS _gold_updated_at
FROM consolidado
