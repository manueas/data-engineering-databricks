WITH municipios AS (
    SELECT
        codigo_municipio_ibge AS sk_geografia,
        codigo_municipio_ibge,
        nome_municipio,
        codigo_uf_ibge,
        sigla_uf,
        nome_uf,
        sigla_regiao,
        nome_regiao,
        populacao_uf_censo_2022,
        'MUNICIPIO' AS tipo_entidade_geografica
    FROM IDENTIFIER(:catalog || '.' || :schema_silver || '.ibge_localidades_pop')
),
ufs_agregadas AS (
    SELECT DISTINCT
        CONCAT('UF_', sigla_uf) AS sk_geografia,
        CAST(NULL AS STRING) AS codigo_municipio_ibge,
        CONCAT('Estado de ', nome_uf) AS nome_municipio,
        codigo_uf_ibge,
        sigla_uf,
        nome_uf,
        sigla_regiao,
        nome_regiao,
        populacao_uf_censo_2022,
        'UF_AGREGADA' AS tipo_entidade_geografica
    FROM IDENTIFIER(:catalog || '.' || :schema_silver || '.ibge_localidades_pop')
    WHERE sigla_uf IS NOT NULL
),
membros_especiais AS (
    SELECT 'BR' AS sk_geografia, CAST(NULL AS STRING) AS codigo_municipio_ibge, 'Nacional (Todo o Brasil)' AS nome_municipio, '1' AS codigo_uf_ibge, 'BR' AS sigla_uf, 'Brasil' AS nome_uf, 'BR' AS sigla_regiao, 'Nacional' AS nome_regiao, CAST(NULL AS BIGINT) AS populacao_uf_censo_2022, 'ESPECIAL' AS tipo_entidade_geografica
    UNION ALL
    SELECT 'EX', CAST(NULL AS STRING), 'Exterior', '99', 'EX', 'Exterior', 'EX', 'Exterior', CAST(NULL AS BIGINT), 'ESPECIAL'
    UNION ALL
    SELECT 'RG', CAST(NULL AS STRING), 'Regional / Múltiplos Estados', '98', 'RG', 'Regional', 'RG', 'Regional', CAST(NULL AS BIGINT), 'ESPECIAL'
    UNION ALL
    SELECT 'NI', CAST(NULL AS STRING), 'Não Informado', '00', 'NI', 'Não Informado', 'NI', 'Não Informado', CAST(NULL AS BIGINT), 'ESPECIAL'
),
unioned AS (
    SELECT * FROM municipios
    UNION ALL
    SELECT * FROM ufs_agregadas
    UNION ALL
    SELECT * FROM membros_especiais
)
SELECT
    sk_geografia,
    codigo_municipio_ibge,
    nome_municipio,
    codigo_uf_ibge,
    sigla_uf,
    nome_uf,
    sigla_regiao,
    nome_regiao,
    populacao_uf_censo_2022,
    tipo_entidade_geografica,
    CURRENT_TIMESTAMP() AS _gold_updated_at
FROM unioned
