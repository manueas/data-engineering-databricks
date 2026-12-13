WITH ufs_ativas AS (
    SELECT DISTINCT sigla_uf
    FROM IDENTIFIER(:catalog || '.' || :schema_silver || '.ibge_localidades_pop')
    WHERE sigla_uf IS NOT NULL
    UNION
    SELECT 'BR' AS sigla_uf
    UNION
    SELECT 'EX' AS sigla_uf
    UNION
    SELECT 'RG' AS sigla_uf
    UNION
    SELECT 'NI' AS sigla_uf
),
meses AS (
    SELECT DISTINCT ano_mes FROM IDENTIFIER(:catalog || '.' || :schema_silver || '.bcb_dolar_mensal')
    UNION
    SELECT DISTINCT ano_mes FROM IDENTIFIER(:catalog || '.' || :schema_silver || '.ibge_ipca_regional')
    UNION
    SELECT DISTINCT data_referencia AS ano_mes FROM IDENTIFIER(:catalog || '.' || :schema_silver || '.bcb_focus_mensal')
),
ipca_uf AS (
    SELECT
        ano_mes,
        sigla_uf,
        AVG(ipca_variacao_mensal_pct) AS ipca_uf_pct
    FROM IDENTIFIER(:catalog || '.' || :schema_silver || '.ibge_ipca_regional')
    WHERE sigla_uf <> 'BR' AND sigla_uf <> 'RG'
    GROUP BY ano_mes, sigla_uf
),
ipca_nacional AS (
    SELECT
        ano_mes,
        AVG(ipca_variacao_mensal_pct) AS ipca_nacional_pct
    FROM IDENTIFIER(:catalog || '.' || :schema_silver || '.ibge_ipca_regional')
    WHERE sigla_uf = 'BR'
    GROUP BY ano_mes
),
focus_latest AS (
    SELECT
        data_referencia AS ano_mes,
        mediana_expectativa AS focus_ipca_mediana_pct,
        media_expectativa AS focus_ipca_media_pct,
        desvio_padrao AS focus_ipca_desvio_padrao,
        numero_respondentes AS focus_numero_respondentes,
        ROW_NUMBER() OVER (
            PARTITION BY data_referencia
            ORDER BY data_pesquisa DESC
        ) AS _rn
    FROM IDENTIFIER(:catalog || '.' || :schema_silver || '.bcb_focus_mensal')
    WHERE indicador = 'IPCA'
),
base_grid AS (
    SELECT
        m.ano_mes,
        u.sigla_uf
    FROM meses m
    CROSS JOIN ufs_ativas u
)
SELECT
    CONCAT(g.ano_mes, '_', g.sigla_uf) AS sk_macro_mensal,
    g.ano_mes,
    g.sigla_uf,
    d.ptax_media_mensal,
    d.ptax_min_mensal,
    d.ptax_max_mensal,
    d.qtd_dias_uteis,
    COALESCE(iu.ipca_uf_pct, inat.ipca_nacional_pct) AS ipca_mensal_pct,
    CASE
        WHEN iu.ipca_uf_pct IS NOT NULL THEN 'REGIONAL_UF'
        WHEN inat.ipca_nacional_pct IS NOT NULL THEN 'NACIONAL_FALLBACK'
        ELSE 'INDISPONIVEL'
    END AS origem_ipca,
    fl.focus_ipca_mediana_pct,
    fl.focus_ipca_media_pct,
    fl.focus_ipca_desvio_padrao,
    fl.focus_numero_respondentes,
    CAST(
        COALESCE(iu.ipca_uf_pct, inat.ipca_nacional_pct) - fl.focus_ipca_mediana_pct
        AS DECIMAL(10, 4)
    ) AS desvio_focus_ipca_pp,
    CURRENT_TIMESTAMP() AS _gold_updated_at
FROM base_grid g
LEFT JOIN IDENTIFIER(:catalog || '.' || :schema_silver || '.bcb_dolar_mensal') d
    ON g.ano_mes = d.ano_mes
LEFT JOIN ipca_uf iu
    ON g.ano_mes = iu.ano_mes
    AND g.sigla_uf = iu.sigla_uf
LEFT JOIN ipca_nacional inat
    ON g.ano_mes = inat.ano_mes
LEFT JOIN focus_latest fl
    ON g.ano_mes = fl.ano_mes
    AND fl._rn = 1
