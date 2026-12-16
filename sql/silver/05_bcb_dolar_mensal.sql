WITH daily_dedup AS (
    SELECT
        COALESCE(
            TRY_TO_DATE(TRIM(CAST(data AS STRING)), 'dd/MM/yyyy'),
            TRY_TO_DATE(TRIM(CAST(data AS STRING)), 'yyyy-MM-dd')
        ) AS data_cotacao,
        COALESCE(
            TRY_CAST(valor AS DECIMAL(18, 4)),
            TRY_CAST(REPLACE(TRIM(CAST(valor AS STRING)), ',', '.') AS DECIMAL(18, 4))
        ) AS taxa_ptax_venda,
        _run_id
    FROM IDENTIFIER(:catalog || '.' || :schema_bronze || '.bcb_ptax')
    WHERE data IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY TRIM(CAST(data AS STRING))
        ORDER BY _ingested_at_utc DESC, _extraction_date DESC
    ) = 1
),
monthly AS (
    SELECT
        DATE_FORMAT(data_cotacao, 'yyyy-MM') AS ano_mes,
        CAST(AVG(taxa_ptax_venda) AS DECIMAL(18, 4)) AS ptax_media_mensal,
        CAST(MIN(taxa_ptax_venda) AS DECIMAL(18, 4)) AS ptax_min_mensal,
        CAST(MAX(taxa_ptax_venda) AS DECIMAL(18, 4)) AS ptax_max_mensal,
        COUNT(*) AS qtd_dias_uteis,
        MAX(_run_id) AS _last_run_id
    FROM daily_dedup
    WHERE data_cotacao IS NOT NULL
      AND taxa_ptax_venda IS NOT NULL
    GROUP BY DATE_FORMAT(data_cotacao, 'yyyy-MM')
)
SELECT
    ano_mes,
    ptax_media_mensal,
    ptax_min_mensal,
    ptax_max_mensal,
    qtd_dias_uteis,
    SHA2(
        TO_JSON(
            NAMED_STRUCT(
                'ano_mes', ano_mes,
                'ptax_media_mensal', ptax_media_mensal,
                'ptax_min_mensal', ptax_min_mensal,
                'ptax_max_mensal', ptax_max_mensal,
                'qtd_dias_uteis', qtd_dias_uteis
            )
        ),
        256
    ) AS _record_hash,
    _last_run_id,
    CURRENT_TIMESTAMP() AS _silver_updated_at
FROM monthly
