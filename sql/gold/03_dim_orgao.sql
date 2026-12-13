WITH orgaos_convenios AS (
    SELECT
        TRIM(codigo_orgao) AS codigo_orgao,
        MAX(nome_orgao) AS nome_orgao,
        MAX(codigo_orgao_maximo) AS codigo_orgao_maximo,
        MAX(nome_orgao_maximo) AS nome_orgao_maximo
    FROM IDENTIFIER(:catalog || '.' || :schema_silver || '.convenios')
    WHERE codigo_orgao IS NOT NULL AND TRIM(codigo_orgao) <> ''
    GROUP BY TRIM(codigo_orgao)
),
membro_nao_informado AS (
    SELECT
        'NI' AS codigo_orgao,
        'Órgão Não Informado' AS nome_orgao,
        'NI' AS codigo_orgao_maximo,
        'Órgão Superior Não Informado' AS nome_orgao_maximo
),
unioned AS (
    SELECT * FROM orgaos_convenios
    UNION ALL
    SELECT * FROM membro_nao_informado
    WHERE NOT EXISTS (SELECT 1 FROM orgaos_convenios WHERE codigo_orgao = 'NI')
)
SELECT
    codigo_orgao AS sk_orgao,
    codigo_orgao,
    nome_orgao,
    codigo_orgao_maximo,
    nome_orgao_maximo,
    'FEDERAL' AS esfera_governo,
    CURRENT_TIMESTAMP() AS _gold_updated_at
FROM unioned
