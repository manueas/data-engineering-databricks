WITH base AS (
    SELECT
        TRIM(CAST(codigoEmenda AS STRING)) AS codigo_emenda,
        TRY_CAST(ano AS INT) AS ano,
        TRIM(CAST(tipoEmenda AS STRING)) AS tipo_emenda,
        TRIM(CAST(autor AS STRING)) AS autor,
        TRIM(CAST(nomeAutor AS STRING)) AS nome_autor,
        TRIM(CAST(numeroEmenda AS STRING)) AS numero_emenda,
        UPPER(TRIM(CAST(localidadeDoGasto AS STRING))) AS localidade_gasto_raw,
        TRIM(CAST(funcao AS STRING)) AS funcao,
        TRIM(CAST(subfuncao AS STRING)) AS subfuncao,
        COALESCE(
            TRY_CAST(REPLACE(REPLACE(TRIM(CAST(valorEmpenhado AS STRING)), '.', ''), ',', '.') AS DECIMAL(18, 2)),
            TRY_CAST(valorEmpenhado AS DECIMAL(18, 2)),
            CAST(0.00 AS DECIMAL(18, 2))
        ) AS valor_empenhado_brl,
        COALESCE(
            TRY_CAST(REPLACE(REPLACE(TRIM(CAST(valorLiquidado AS STRING)), '.', ''), ',', '.') AS DECIMAL(18, 2)),
            TRY_CAST(valorLiquidado AS DECIMAL(18, 2)),
            CAST(0.00 AS DECIMAL(18, 2))
        ) AS valor_liquidado_brl,
        COALESCE(
            TRY_CAST(REPLACE(REPLACE(TRIM(CAST(valorPago AS STRING)), '.', ''), ',', '.') AS DECIMAL(18, 2)),
            TRY_CAST(valorPago AS DECIMAL(18, 2)),
            CAST(0.00 AS DECIMAL(18, 2))
        ) AS valor_pago_brl,
        COALESCE(
            TRY_CAST(REPLACE(REPLACE(TRIM(CAST(valorRestoInscrito AS STRING)), '.', ''), ',', '.') AS DECIMAL(18, 2)),
            TRY_CAST(valorRestoInscrito AS DECIMAL(18, 2)),
            CAST(0.00 AS DECIMAL(18, 2))
        ) AS valor_resto_inscrito_brl,
        COALESCE(
            TRY_CAST(REPLACE(REPLACE(TRIM(CAST(valorRestoCancelado AS STRING)), '.', ''), ',', '.') AS DECIMAL(18, 2)),
            TRY_CAST(valorRestoCancelado AS DECIMAL(18, 2)),
            CAST(0.00 AS DECIMAL(18, 2))
        ) AS valor_resto_cancelado_brl,
        COALESCE(
            TRY_CAST(REPLACE(REPLACE(TRIM(CAST(valorRestoPago AS STRING)), '.', ''), ',', '.') AS DECIMAL(18, 2)),
            TRY_CAST(valorRestoPago AS DECIMAL(18, 2)),
            CAST(0.00 AS DECIMAL(18, 2))
        ) AS valor_resto_pago_brl,
        _extraction_date,
        _ingested_at_utc,
        _run_id
    FROM IDENTIFIER(:catalog || '.' || :schema_bronze || '.transparencia_emendas')
    WHERE codigoEmenda IS NOT NULL
),
mapped AS (
    SELECT
        codigo_emenda,
        ano,
        tipo_emenda,
        COALESCE(NULLIF(nome_autor, ''), autor) AS autor,
        numero_emenda,
        localidade_gasto_raw,
        CASE
            WHEN localidade_gasto_raw RLIKE '^[A-Z]{2}$' THEN localidade_gasto_raw
            WHEN localidade_gasto_raw LIKE '% - %' AND LENGTH(SPLIT(localidade_gasto_raw, ' - ')[1]) = 2
                THEN SPLIT(localidade_gasto_raw, ' - ')[1]
            WHEN localidade_gasto_raw IN ('NACIONAL', 'BRASIL', 'TODO O BRASIL') THEN 'BR'
            WHEN localidade_gasto_raw LIKE '%EXTERIOR%' THEN 'EX'
            WHEN localidade_gasto_raw LIKE '%REGIONAL%' OR localidade_gasto_raw LIKE '%MULTIPLO%' OR localidade_gasto_raw LIKE '%MÚLTIPLO%' THEN 'RG'
            ELSE 'NI'
        END AS sigla_uf,
        funcao,
        subfuncao,
        valor_empenhado_brl,
        valor_liquidado_brl,
        valor_pago_brl,
        valor_resto_inscrito_brl,
        valor_resto_cancelado_brl,
        valor_resto_pago_brl,
        _run_id,
        ROW_NUMBER() OVER (
            PARTITION BY codigo_emenda
            ORDER BY _ingested_at_utc DESC, _extraction_date DESC
        ) AS _rn
    FROM base
)
SELECT
    codigo_emenda,
    ano,
    tipo_emenda,
    autor,
    numero_emenda,
    localidade_gasto_raw AS localidade_do_gasto,
    sigla_uf,
    funcao,
    subfuncao,
    valor_empenhado_brl,
    valor_liquidado_brl,
    valor_pago_brl,
    valor_resto_inscrito_brl,
    valor_resto_cancelado_brl,
    valor_resto_pago_brl,
    SHA2(
        CONCAT_WS(
            '||',
            codigo_emenda,
            COALESCE(CAST(ano AS STRING), ''),
            COALESCE(sigla_uf, ''),
            COALESCE(funcao, ''),
            COALESCE(CAST(valor_empenhado_brl AS STRING), ''),
            COALESCE(CAST(valor_liquidado_brl AS STRING), ''),
            COALESCE(CAST(valor_pago_brl AS STRING), '')
        ),
        256
    ) AS _record_hash,
    _run_id AS _last_run_id,
    CURRENT_TIMESTAMP() AS _silver_updated_at
FROM mapped
WHERE _rn = 1
