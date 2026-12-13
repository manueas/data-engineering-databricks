WITH exploded AS (
    SELECT
        CONCAT(SUBSTR(TRIM(CAST(period_key AS STRING)), 1, 4), '-', SUBSTR(TRIM(CAST(period_key AS STRING)), 5, 2)) AS ano_mes,
        TRIM(CAST(s.localidade.id AS STRING)) AS codigo_localidade_ibge,
        TRIM(CAST(s.localidade.nome AS STRING)) AS nome_localidade_ibge,
        TRIM(CAST(s.localidade.nivel.nome AS STRING)) AS nivel_territorial,
        TRY_CAST(NULLIF(NULLIF(TRIM(CAST(ipca_val AS STRING)), '...'), '-') AS DECIMAL(10, 4)) AS ipca_variacao_mensal_pct,
        b._extraction_date,
        b._ingested_at_utc,
        b._run_id
    FROM IDENTIFIER(:catalog || '.' || :schema_bronze || '.ibge_ipca') b
    LATERAL VIEW EXPLODE(b.resultados) r_exp AS r
    LATERAL VIEW EXPLODE(r.series) s_exp AS s
    LATERAL VIEW EXPLODE(FROM_JSON(TO_JSON(s.serie), 'MAP<STRING,STRING>')) m_exp AS period_key, ipca_val
    WHERE s.localidade.id IS NOT NULL
      AND LENGTH(TRIM(CAST(period_key AS STRING))) = 6
),
dedup AS (
    SELECT
        ano_mes,
        codigo_localidade_ibge,
        nome_localidade_ibge,
        nivel_territorial,
        CASE
            WHEN codigo_localidade_ibge = '1' THEN 'BR'
            WHEN codigo_localidade_ibge IN ('11','12','13','14','15','16','17') THEN
                CASE codigo_localidade_ibge
                    WHEN '11' THEN 'RO' WHEN '12' THEN 'AC' WHEN '13' THEN 'AM'
                    WHEN '14' THEN 'RR' WHEN '15' THEN 'PA' WHEN '16' THEN 'AP' ELSE 'TO'
                END
            WHEN codigo_localidade_ibge IN ('21','22','23','24','25','26','27','28','29') THEN
                CASE codigo_localidade_ibge
                    WHEN '21' THEN 'MA' WHEN '22' THEN 'PI' WHEN '23' THEN 'CE'
                    WHEN '24' THEN 'RN' WHEN '25' THEN 'PB' WHEN '26' THEN 'PE'
                    WHEN '27' THEN 'AL' WHEN '28' THEN 'SE' ELSE 'BA'
                END
            WHEN codigo_localidade_ibge IN ('31','32','33','35') THEN
                CASE codigo_localidade_ibge
                    WHEN '31' THEN 'MG' WHEN '32' THEN 'ES' WHEN '33' THEN 'RJ' ELSE 'SP'
                END
            WHEN codigo_localidade_ibge IN ('41','42','43') THEN
                CASE codigo_localidade_ibge
                    WHEN '41' THEN 'PR' WHEN '42' THEN 'SC' ELSE 'RS'
                END
            WHEN codigo_localidade_ibge IN ('50','51','52','53') THEN
                CASE codigo_localidade_ibge
                    WHEN '50' THEN 'MS' WHEN '51' THEN 'MT' WHEN '52' THEN 'GO' ELSE 'DF'
                END
            ELSE 'RG'
        END AS sigla_uf,
        ipca_variacao_mensal_pct,
        _run_id,
        ROW_NUMBER() OVER (
            PARTITION BY ano_mes, codigo_localidade_ibge
            ORDER BY _ingested_at_utc DESC, _extraction_date DESC
        ) AS _rn
    FROM exploded
)
SELECT
    ano_mes,
    codigo_localidade_ibge,
    nome_localidade_ibge,
    nivel_territorial,
    sigla_uf,
    ipca_variacao_mensal_pct,
    SHA2(
        CONCAT_WS(
            '||',
            ano_mes,
            codigo_localidade_ibge,
            COALESCE(sigla_uf, ''),
            COALESCE(CAST(ipca_variacao_mensal_pct AS STRING), '')
        ),
        256
    ) AS _record_hash,
    _run_id AS _last_run_id,
    CURRENT_TIMESTAMP() AS _silver_updated_at
FROM dedup
WHERE _rn = 1
