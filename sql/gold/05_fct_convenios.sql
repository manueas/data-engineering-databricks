WITH macro_ref AS (
    SELECT
        sk_macro_mensal,
        ano_mes,
        sigla_uf,
        ptax_media_mensal,
        ipca_mensal_pct
    FROM IDENTIFIER(:catalog || '.' || :schema_gold_staging || '.dim_macro_mensal')
),
enriched AS (
    SELECT
        c.id_convenio,
        c.numero_convenio,
        c.situacao,
        c.tipo_instrumento,
        c.objeto,
        c.documento_convenente,
        c.tipo_pessoa_convenente,
        c.nome_convenente,
        CAST(DATE_FORMAT(c.data_inicio_vigencia, 'yyyyMMdd') AS INT) AS sk_tempo_inicio,
        CAST(DATE_FORMAT(c.data_fim_vigencia, 'yyyyMMdd') AS INT) AS sk_tempo_fim,
        COALESCE(gm.sk_geografia, guf.sk_geografia, 'NI') AS sk_geografia,
        COALESCE(o.sk_orgao, 'NI') AS sk_orgao,
        m.sk_macro_mensal,
        COALESCE(gm.sigla_uf, guf.sigla_uf, c.sigla_uf, 'NI') AS sigla_uf,
        c.ano_mes,
        c.data_inicio_vigencia,
        c.data_fim_vigencia,
        c.data_publicacao,
        c.data_ultima_liberacao,
        c.valor_global_brl,
        c.valor_liberado_brl,
        c.valor_contrapartida_brl,
        CASE
            WHEN c.valor_global_brl > 0
                THEN CAST((c.valor_liberado_brl / c.valor_global_brl) * 100 AS DECIMAL(10, 2))
            ELSE CAST(0.00 AS DECIMAL(10, 2))
        END AS pct_execucao_financeira,
        CASE
            WHEN c.valor_global_brl > 0
                THEN CAST((c.valor_contrapartida_brl / c.valor_global_brl) * 100 AS DECIMAL(10, 2))
            ELSE CAST(0.00 AS DECIMAL(10, 2))
        END AS pct_contrapartida,
        CASE
            WHEN m.ptax_media_mensal IS NOT NULL AND m.ptax_media_mensal > 0
                THEN CAST(c.valor_global_brl / m.ptax_media_mensal AS DECIMAL(18, 2))
            ELSE CAST(NULL AS DECIMAL(18, 2))
        END AS valor_global_usd,
        CASE
            WHEN m.ptax_media_mensal IS NOT NULL AND m.ptax_media_mensal > 0
                THEN CAST(c.valor_liberado_brl / m.ptax_media_mensal AS DECIMAL(18, 2))
            ELSE CAST(NULL AS DECIMAL(18, 2))
        END AS valor_liberado_usd,
        CAST(1 + (COALESCE(m.ipca_mensal_pct, 0) / 100.0) AS DECIMAL(10, 6)) AS fator_erosao_ipca,
        CAST(
            c.valor_liberado_brl / (1 + (COALESCE(m.ipca_mensal_pct, 0) / 100.0))
            AS DECIMAL(18, 2)
        ) AS valor_real_deflacionado_brl,
        DATEDIFF(c.data_fim_vigencia, c.data_inicio_vigencia) AS dias_vigencia,
        DATEDIFF(CURRENT_DATE(), COALESCE(c.data_ultima_liberacao, c.data_inicio_vigencia)) AS dias_desde_ultima_liberacao,
        CASE
            WHEN UPPER(COALESCE(c.situacao, '')) LIKE '%EXECU%'
                 AND DATEDIFF(CURRENT_DATE(), COALESCE(c.data_ultima_liberacao, c.data_inicio_vigencia)) > 180
                 AND c.valor_liberado_brl < c.valor_global_brl
                THEN TRUE
            ELSE FALSE
        END AS alerta_execucao_parada
    FROM IDENTIFIER(:catalog || '.' || :schema_silver || '.convenios') c
    LEFT JOIN IDENTIFIER(:catalog || '.' || :schema_gold_staging || '.dim_geografia') gm
        ON c.codigo_municipio_ibge = gm.codigo_municipio_ibge
        AND gm.tipo_entidade_geografica = 'MUNICIPIO'
    LEFT JOIN IDENTIFIER(:catalog || '.' || :schema_gold_staging || '.dim_geografia') guf
        ON c.sigla_uf = guf.sigla_uf
        AND guf.tipo_entidade_geografica IN ('UF_AGREGADA', 'ESPECIAL')
    LEFT JOIN IDENTIFIER(:catalog || '.' || :schema_gold_staging || '.dim_orgao') o
        ON c.codigo_orgao = o.codigo_orgao
    LEFT JOIN macro_ref m
        ON c.ano_mes = m.ano_mes
        AND COALESCE(gm.sigla_uf, guf.sigla_uf, c.sigla_uf, 'NI') = m.sigla_uf
)
SELECT
    *,
    DENSE_RANK() OVER (
        PARTITION BY sigla_uf, sk_orgao
        ORDER BY valor_global_brl DESC
    ) AS rank_valor_orgao_uf,
    SUM(valor_global_brl) OVER (
        PARTITION BY sigla_uf
        ORDER BY ano_mes
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS acumulado_uf_mes_brl,
    CURRENT_TIMESTAMP() AS _gold_updated_at
FROM enriched
