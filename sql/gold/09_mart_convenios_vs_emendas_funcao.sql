WITH emendas_agg AS (
    SELECT
        sigla_uf,
        ano,
        COALESCE(NULLIF(TRIM(funcao), ''), 'NÃO INFORMADA') AS tema_funcao,
        COUNT(*) AS qtd_emendas,
        CAST(SUM(valor_empenhado_brl) AS DECIMAL(18, 2)) AS total_empenhado_emendas_brl,
        CAST(SUM(valor_pago_brl) AS DECIMAL(18, 2)) AS total_pago_emendas_brl
    FROM IDENTIFIER(:catalog || '.' || :schema_gold_staging || '.fct_emendas')
    GROUP BY sigla_uf, ano, COALESCE(NULLIF(TRIM(funcao), ''), 'NÃO INFORMADA')
),
convenios_uf_ano AS (
    SELECT
        sigla_uf,
        CAST(SUBSTR(ano_mes, 1, 4) AS INT) AS ano,
        COUNT(*) AS qtd_convenios_uf_ano,
        CAST(SUM(valor_global_brl) AS DECIMAL(18, 2)) AS total_global_convenios_uf_ano_brl,
        CAST(SUM(valor_liberado_brl) AS DECIMAL(18, 2)) AS total_liberado_convenios_uf_ano_brl
    FROM IDENTIFIER(:catalog || '.' || :schema_gold_staging || '.fct_convenios')
    GROUP BY sigla_uf, CAST(SUBSTR(ano_mes, 1, 4) AS INT)
),
macro_uf_ano AS (
    SELECT
        sigla_uf,
        CAST(SUBSTR(ano_mes, 1, 4) AS INT) AS ano,
        CAST(AVG(ipca_mensal_pct) AS DECIMAL(10, 4)) AS ipca_medio_anual_pct,
        CAST(AVG(desvio_focus_ipca_pp) AS DECIMAL(10, 4)) AS desvio_focus_medio_pp
    FROM IDENTIFIER(:catalog || '.' || :schema_gold_staging || '.dim_macro_mensal')
    GROUP BY sigla_uf, CAST(SUBSTR(ano_mes, 1, 4) AS INT)
)
SELECT
    e.sigla_uf,
    e.ano,
    e.tema_funcao,
    e.qtd_emendas,
    e.total_empenhado_emendas_brl,
    e.total_pago_emendas_brl,
    COALESCE(c.qtd_convenios_uf_ano, 0) AS qtd_convenios_uf_ano,
    COALESCE(c.total_global_convenios_uf_ano_brl, CAST(0.00 AS DECIMAL(18, 2))) AS total_global_convenios_uf_ano_brl,
    COALESCE(c.total_liberado_convenios_uf_ano_brl, CAST(0.00 AS DECIMAL(18, 2))) AS total_liberado_convenios_uf_ano_brl,
    CASE
        WHEN COALESCE(c.total_liberado_convenios_uf_ano_brl, 0) > 0
            THEN CAST(e.total_pago_emendas_brl / c.total_liberado_convenios_uf_ano_brl AS DECIMAL(10, 4))
        ELSE CAST(NULL AS DECIMAL(10, 4))
    END AS ratio_emendas_sobre_convenios,
    m.ipca_medio_anual_pct,
    m.desvio_focus_medio_pp,
    CURRENT_TIMESTAMP() AS _gold_updated_at
FROM emendas_agg e
LEFT JOIN convenios_uf_ano c
    ON e.sigla_uf = c.sigla_uf
    AND e.ano = c.ano
LEFT JOIN macro_uf_ano m
    ON e.sigla_uf = m.sigla_uf
    AND e.ano = m.ano
