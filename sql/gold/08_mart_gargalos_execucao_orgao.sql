WITH agg_orgao AS (
    SELECT
        f.sk_orgao AS codigo_orgao,
        o.nome_orgao,
        o.nome_orgao_maximo,
        COUNT(*) AS qtd_convenios,
        SUM(CASE WHEN f.alerta_execucao_parada THEN 1 ELSE 0 END) AS qtd_alertas_parados,
        CAST(SUM(f.valor_global_brl) AS DECIMAL(18, 2)) AS valor_global_total_brl,
        CAST(SUM(f.valor_liberado_brl) AS DECIMAL(18, 2)) AS valor_liberado_total_brl,
        CAST(SUM(f.valor_global_brl - f.valor_liberado_brl) AS DECIMAL(18, 2)) AS valor_retido_brl,
        CAST(AVG(f.pct_execucao_financeira) AS DECIMAL(10, 2)) AS pct_execucao_media,
        CAST(AVG(f.dias_desde_ultima_liberacao) AS DECIMAL(10, 2)) AS media_dias_sem_liberacao
    FROM IDENTIFIER(:catalog || '.' || :schema_gold_staging || '.fct_convenios') f
    LEFT JOIN IDENTIFIER(:catalog || '.' || :schema_gold_staging || '.dim_orgao') o
        ON f.sk_orgao = o.sk_orgao
    GROUP BY f.sk_orgao, o.nome_orgao, o.nome_orgao_maximo
)
SELECT
    *,
    CASE
        WHEN qtd_convenios > 0
            THEN CAST((qtd_alertas_parados * 100.0) / qtd_convenios AS DECIMAL(10, 2))
        ELSE CAST(0.00 AS DECIMAL(10, 2))
    END AS pct_convenios_parados,
    DENSE_RANK() OVER (ORDER BY valor_retido_brl DESC) AS rank_gargalo_valor_retido,
    CURRENT_TIMESTAMP() AS _gold_updated_at
FROM agg_orgao
