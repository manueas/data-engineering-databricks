WITH macro_anual AS (
    SELECT
        SUBSTR(ano_mes, 1, 4) AS ano_str,
        sigla_uf,
        CAST(AVG(ptax_media_mensal) AS DECIMAL(18, 4)) AS ptax_media_anual,
        CAST(AVG(ipca_mensal_pct) AS DECIMAL(10, 4)) AS ipca_medio_anual_pct
    FROM IDENTIFIER(:catalog || '.' || :schema_gold_staging || '.dim_macro_mensal')
    GROUP BY SUBSTR(ano_mes, 1, 4), sigla_uf
),
enriched AS (
    SELECT
        e.codigo_emenda,
        e.ano,
        COALESCE(g.sk_geografia, 'NI') AS sk_geografia,
        COALESCE(g.sigla_uf, e.sigla_uf, 'NI') AS sigla_uf,
        e.tipo_emenda,
        e.autor,
        e.numero_emenda,
        e.localidade_do_gasto,
        e.funcao,
        e.subfuncao,
        e.valor_empenhado_brl,
        e.valor_liquidado_brl,
        e.valor_pago_brl,
        e.valor_resto_inscrito_brl,
        e.valor_resto_cancelado_brl,
        e.valor_resto_pago_brl,
        CASE
            WHEN e.valor_empenhado_brl > 0
                THEN TRY_CAST((e.valor_liquidado_brl / e.valor_empenhado_brl) * 100 AS DECIMAL(18, 2))
            ELSE CAST(0.00 AS DECIMAL(18, 2))
        END AS pct_liquidacao_sobre_empenho,
        CASE
            WHEN e.valor_empenhado_brl > 0
                THEN TRY_CAST((e.valor_pago_brl / e.valor_empenhado_brl) * 100 AS DECIMAL(18, 2))
            ELSE CAST(0.00 AS DECIMAL(18, 2))
        END AS pct_pagamento_sobre_empenho,
        CASE
            WHEN e.valor_resto_inscrito_brl > 0
                THEN TRY_CAST((e.valor_resto_cancelado_brl / e.valor_resto_inscrito_brl) * 100 AS DECIMAL(18, 2))
            ELSE CAST(0.00 AS DECIMAL(18, 2))
        END AS taxa_cancelamento_restos_pct,
        CASE
            WHEN ma.ptax_media_anual IS NOT NULL AND ma.ptax_media_anual > 0
                THEN CAST(e.valor_pago_brl / ma.ptax_media_anual AS DECIMAL(18, 2))
            ELSE CAST(NULL AS DECIMAL(18, 2))
        END AS valor_pago_usd_medio_ano,
        ma.ipca_medio_anual_pct
    FROM IDENTIFIER(:catalog || '.' || :schema_silver || '.emendas') e
    LEFT JOIN IDENTIFIER(:catalog || '.' || :schema_gold_staging || '.dim_geografia') g
        ON e.sigla_uf = g.sigla_uf
        AND g.tipo_entidade_geografica IN ('UF_AGREGADA', 'ESPECIAL')
    LEFT JOIN macro_anual ma
        ON CAST(e.ano AS STRING) = ma.ano_str
        AND COALESCE(g.sigla_uf, e.sigla_uf, 'NI') = ma.sigla_uf
)
SELECT
    *,
    DENSE_RANK() OVER (
        PARTITION BY ano
        ORDER BY valor_pago_brl DESC
    ) AS rank_autor_ano,
    CURRENT_TIMESTAMP() AS _gold_updated_at
FROM enriched
