WITH municipios_dedup AS (
    SELECT
        TRIM(CAST(id AS STRING)) AS codigo_municipio_ibge,
        TRIM(CAST(nome AS STRING)) AS nome_municipio,
        TRIM(CAST(microrregiao.mesorregiao.UF.id AS STRING)) AS codigo_uf_ibge,
        UPPER(TRIM(CAST(microrregiao.mesorregiao.UF.sigla AS STRING))) AS sigla_uf,
        TRIM(CAST(microrregiao.mesorregiao.UF.nome AS STRING)) AS nome_uf,
        UPPER(TRIM(CAST(microrregiao.mesorregiao.UF.regiao.sigla AS STRING))) AS sigla_regiao,
        TRIM(CAST(microrregiao.mesorregiao.UF.regiao.nome AS STRING)) AS nome_regiao,
        _run_id,
        ROW_NUMBER() OVER (
            PARTITION BY CAST(id AS STRING)
            ORDER BY _ingested_at_utc DESC, _extraction_date DESC
        ) AS _rn
    FROM IDENTIFIER(:catalog || '.' || :schema_bronze || '.ibge_municipios')
    WHERE id IS NOT NULL
),
pop_uf_exploded AS (
    SELECT
        TRIM(CAST(s.localidade.id AS STRING)) AS codigo_uf_ibge,
        TRY_CAST(NULLIF(NULLIF(TRIM(CAST(v.value AS STRING)), '...'), '-') AS BIGINT) AS populacao_uf_censo_2022,
        ROW_NUMBER() OVER (
            PARTITION BY CAST(s.localidade.id AS STRING)
            ORDER BY p._ingested_at_utc DESC, p._extraction_date DESC
        ) AS _rn
    FROM IDENTIFIER(:catalog || '.' || :schema_bronze || '.ibge_populacao') p
    LATERAL VIEW EXPLODE(p.resultados) r_exp AS r
    LATERAL VIEW EXPLODE(r.series) s_exp AS s
    LATERAL VIEW EXPLODE(FROM_JSON(TO_JSON(s.serie), 'MAP<STRING,STRING>')) v_exp AS k, v
    WHERE s.localidade.id IS NOT NULL
)
SELECT
    m.codigo_municipio_ibge,
    m.nome_municipio,
    m.codigo_uf_ibge,
    m.sigla_uf,
    m.nome_uf,
    m.sigla_regiao,
    m.nome_regiao,
    p.populacao_uf_censo_2022,
    SHA2(
        CONCAT_WS(
            '||',
            m.codigo_municipio_ibge,
            COALESCE(m.nome_municipio, ''),
            COALESCE(m.sigla_uf, ''),
            COALESCE(CAST(p.populacao_uf_censo_2022 AS STRING), '')
        ),
        256
    ) AS _record_hash,
    m._run_id AS _last_run_id,
    CURRENT_TIMESTAMP() AS _silver_updated_at
FROM municipios_dedup m
LEFT JOIN pop_uf_exploded p
    ON m.codigo_uf_ibge = p.codigo_uf_ibge
    AND p._rn = 1
WHERE m._rn = 1
