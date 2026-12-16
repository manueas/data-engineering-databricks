WITH municipios_dedup AS (
    SELECT
        TRIM(CAST(id AS STRING)) AS codigo_municipio_ibge,
        TRIM(CAST(nome AS STRING)) AS nome_municipio,
        TRIM(CAST(COALESCE(microrregiao.mesorregiao.UF.id, `regiao-imediata`.`regiao-intermediaria`.UF.id) AS STRING)) AS codigo_uf_ibge,
        UPPER(TRIM(CAST(COALESCE(microrregiao.mesorregiao.UF.sigla, `regiao-imediata`.`regiao-intermediaria`.UF.sigla, 'NI') AS STRING))) AS sigla_uf,
        TRIM(CAST(COALESCE(microrregiao.mesorregiao.UF.nome, `regiao-imediata`.`regiao-intermediaria`.UF.nome, 'Não Informado') AS STRING)) AS nome_uf,
        UPPER(TRIM(CAST(COALESCE(microrregiao.mesorregiao.UF.regiao.sigla, `regiao-imediata`.`regiao-intermediaria`.UF.regiao.sigla, 'NI') AS STRING))) AS sigla_regiao,
        TRIM(CAST(COALESCE(microrregiao.mesorregiao.UF.regiao.nome, `regiao-imediata`.`regiao-intermediaria`.UF.regiao.nome, 'Não Informado') AS STRING)) AS nome_regiao,
        _run_id
    FROM IDENTIFIER(:catalog || '.' || :schema_bronze || '.ibge_municipios')
    WHERE id IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY CAST(id AS STRING)
        ORDER BY _ingested_at_utc DESC, _extraction_date DESC
    ) = 1
),
pop_uf_exploded AS (
    SELECT
        TRIM(CAST(s.localidade.id AS STRING)) AS codigo_uf_ibge,
        TRY_CAST(NULLIF(NULLIF(TRIM(CAST(v AS STRING)), '...'), '-') AS BIGINT) AS populacao_uf_censo_2022
    FROM IDENTIFIER(:catalog || '.' || :schema_bronze || '.ibge_populacao') p
    LATERAL VIEW EXPLODE(p.resultados) r_exp AS r
    LATERAL VIEW EXPLODE(r.series) s_exp AS s
    LATERAL VIEW EXPLODE(FROM_JSON(TO_JSON(s.serie), 'MAP<STRING,STRING>')) v_exp AS k, v
    WHERE s.localidade.id IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY CAST(s.localidade.id AS STRING)
        ORDER BY p._ingested_at_utc DESC, p._extraction_date DESC
    ) = 1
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
        TO_JSON(
            NAMED_STRUCT(
                'codigo_municipio_ibge', m.codigo_municipio_ibge,
                'nome_municipio', m.nome_municipio,
                'sigla_uf', m.sigla_uf,
                'populacao_uf_censo_2022', p.populacao_uf_censo_2022
            )
        ),
        256
    ) AS _record_hash,
    m._run_id AS _last_run_id,
    CURRENT_TIMESTAMP() AS _silver_updated_at
FROM municipios_dedup m
LEFT JOIN pop_uf_exploded p
    ON m.codigo_uf_ibge = p.codigo_uf_ibge
