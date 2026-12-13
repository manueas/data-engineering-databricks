WITH base AS (
    SELECT
        UPPER(TRIM(CAST(Indicador AS STRING))) AS indicador,
        TRY_TO_DATE(TRIM(CAST(Data AS STRING)), 'yyyy-MM-dd') AS data_pesquisa,
        CONCAT(
            SPLIT(TRIM(CAST(DataReferencia AS STRING)), '/')[1],
            '-',
            LPAD(SPLIT(TRIM(CAST(DataReferencia AS STRING)), '/')[0], 2, '0')
        ) AS data_referencia,
        TRY_CAST(Media AS DECIMAL(10, 4)) AS media_expectativa,
        TRY_CAST(Mediana AS DECIMAL(10, 4)) AS mediana_expectativa,
        TRY_CAST(DesvioPadrao AS DECIMAL(10, 4)) AS desvio_padrao,
        TRY_CAST(Minimo AS DECIMAL(10, 4)) AS minimo_expectativa,
        TRY_CAST(Maximo AS DECIMAL(10, 4)) AS maximo_expectativa,
        TRY_CAST(numeroRespondentes AS INT) AS numero_respondentes,
        TRY_CAST(baseCalculo AS INT) AS base_calculo,
        _extraction_date,
        _ingested_at_utc,
        _run_id
    FROM IDENTIFIER(:catalog || '.' || :schema_bronze || '.bcb_focus')
    WHERE UPPER(TRIM(CAST(Indicador AS STRING))) = 'IPCA'
      AND Data IS NOT NULL
      AND DataReferencia IS NOT NULL
),
dedup AS (
    SELECT
        indicador,
        data_pesquisa,
        data_referencia,
        media_expectativa,
        mediana_expectativa,
        desvio_padrao,
        minimo_expectativa,
        maximo_expectativa,
        numero_respondentes,
        base_calculo,
        _run_id,
        ROW_NUMBER() OVER (
            PARTITION BY indicador, data_referencia, data_pesquisa
            ORDER BY COALESCE(base_calculo, 0) ASC, _ingested_at_utc DESC, _extraction_date DESC
        ) AS _rn
    FROM base
    WHERE data_pesquisa IS NOT NULL
)
SELECT
    indicador,
    data_referencia,
    data_pesquisa,
    media_expectativa,
    mediana_expectativa,
    desvio_padrao,
    minimo_expectativa,
    maximo_expectativa,
    numero_respondentes,
    base_calculo,
    SHA2(
        CONCAT_WS(
            '||',
            indicador,
            data_referencia,
            CAST(data_pesquisa AS STRING),
            COALESCE(CAST(mediana_expectativa AS STRING), ''),
            COALESCE(CAST(media_expectativa AS STRING), ''),
            COALESCE(CAST(numero_respondentes AS STRING), '')
        ),
        256
    ) AS _record_hash,
    _run_id AS _last_run_id,
    CURRENT_TIMESTAMP() AS _silver_updated_at
FROM dedup
WHERE _rn = 1
