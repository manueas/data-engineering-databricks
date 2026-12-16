WITH base AS (
    SELECT
        CAST(id AS STRING) AS id_convenio,
        TRIM(CAST(dimConvenio.numero AS STRING)) AS numero_convenio,
        TRIM(CAST(situacao AS STRING)) AS situacao,
        TRIM(CAST(tipoInstrumento.descricao AS STRING)) AS tipo_instrumento,
        TRIM(CAST(dimConvenio.objeto AS STRING)) AS objeto,
        REGEXP_REPLACE(
            TRIM(CAST(COALESCE(convenente.cnpjFormatado, convenente.cpfFormatado) AS STRING)),
            '[^0-9]',
            ''
        ) AS doc_convenente_limpo,
        TRIM(CAST(convenente.nome AS STRING)) AS nome_convenente_bruto,
        TRIM(CAST(orgao.codigoSIAFI AS STRING)) AS codigo_orgao,
        TRIM(CAST(orgao.nome AS STRING)) AS nome_orgao,
        TRIM(CAST(orgao.orgaoMaximo.codigo AS STRING)) AS codigo_orgao_maximo,
        TRIM(CAST(orgao.orgaoMaximo.nome AS STRING)) AS nome_orgao_maximo,
        TRIM(CAST(municipioConvenente.codigoIBGE AS STRING)) AS codigo_municipio_ibge,
        TRIM(CAST(municipioConvenente.nomeIBGE AS STRING)) AS nome_municipio,
        TRIM(CAST(municipioConvenente.uf.sigla AS STRING)) AS raw_uf_sigla,
        TRIM(CAST(municipioConvenente.uf.nome AS STRING)) AS raw_uf_nome,
        COALESCE(
            TRY_TO_DATE(TRIM(CAST(dataInicioVigencia AS STRING)), 'yyyy-MM-dd'),
            TRY_TO_DATE(TRIM(CAST(dataInicioVigencia AS STRING)), 'dd/MM/yyyy')
        ) AS data_inicio_vigencia,
        COALESCE(
            TRY_TO_DATE(TRIM(CAST(dataFinalVigencia AS STRING)), 'yyyy-MM-dd'),
            TRY_TO_DATE(TRIM(CAST(dataFinalVigencia AS STRING)), 'dd/MM/yyyy')
        ) AS data_fim_vigencia,
        COALESCE(
            TRY_TO_DATE(TRIM(CAST(dataPublicacao AS STRING)), 'yyyy-MM-dd'),
            TRY_TO_DATE(TRIM(CAST(dataPublicacao AS STRING)), 'dd/MM/yyyy')
        ) AS data_publicacao,
        COALESCE(
            TRY_TO_DATE(TRIM(CAST(dataUltimaLiberacao AS STRING)), 'yyyy-MM-dd'),
            TRY_TO_DATE(TRIM(CAST(dataUltimaLiberacao AS STRING)), 'dd/MM/yyyy')
        ) AS data_ultima_liberacao,
        COALESCE(
            TRY_CAST(valor AS DECIMAL(18, 2)),
            TRY_CAST(REPLACE(REPLACE(TRIM(CAST(valor AS STRING)), '.', ''), ',', '.') AS DECIMAL(18, 2)),
            CAST(0.00 AS DECIMAL(18, 2))
        ) AS valor_global_brl,
        COALESCE(
            TRY_CAST(valorLiberado AS DECIMAL(18, 2)),
            TRY_CAST(REPLACE(REPLACE(TRIM(CAST(valorLiberado AS STRING)), '.', ''), ',', '.') AS DECIMAL(18, 2)),
            CAST(0.00 AS DECIMAL(18, 2))
        ) AS valor_liberado_brl,
        COALESCE(
            TRY_CAST(valorContrapartida AS DECIMAL(18, 2)),
            TRY_CAST(REPLACE(REPLACE(TRIM(CAST(valorContrapartida AS STRING)), '.', ''), ',', '.') AS DECIMAL(18, 2)),
            CAST(0.00 AS DECIMAL(18, 2))
        ) AS valor_contrapartida_brl,
        _extraction_date,
        _ingested_at_utc,
        _run_id
    FROM IDENTIFIER(:catalog || '.' || :schema_bronze || '.convenios')
    WHERE id IS NOT NULL
),
normalized AS (
    SELECT
        id_convenio,
        numero_convenio,
        situacao,
        tipo_instrumento,
        objeto,
        CASE
            WHEN LENGTH(doc_convenente_limpo) = 11 THEN CONCAT(SUBSTR(doc_convenente_limpo, 1, 3), '.***.***-', SUBSTR(doc_convenente_limpo, 10, 2))
            ELSE doc_convenente_limpo
        END AS documento_convenente,
        CASE
            WHEN LENGTH(doc_convenente_limpo) = 11 THEN 'CPF'
            WHEN LENGTH(doc_convenente_limpo) = 14 THEN 'CNPJ'
            ELSE 'OUTRO'
        END AS tipo_pessoa_convenente,
        CASE
            WHEN LENGTH(doc_convenente_limpo) = 11 THEN 'PESSOA_FISICA_PROTEGIDA_LGPD'
            ELSE nome_convenente_bruto
        END AS nome_convenente,
        codigo_orgao,
        nome_orgao,
        COALESCE(NULLIF(codigo_orgao_maximo, ''), codigo_orgao) AS codigo_orgao_maximo,
        COALESCE(NULLIF(nome_orgao_maximo, ''), nome_orgao) AS nome_orgao_maximo,
        codigo_municipio_ibge,
        nome_municipio,
        CASE
            WHEN LENGTH(raw_uf_sigla) > 2 AND LENGTH(raw_uf_nome) = 2 THEN UPPER(raw_uf_nome)
            WHEN LENGTH(raw_uf_sigla) = 2 THEN UPPER(raw_uf_sigla)
            ELSE 'NI'
        END AS sigla_uf,
        CASE
            WHEN LENGTH(raw_uf_sigla) > 2 AND LENGTH(raw_uf_nome) = 2 THEN raw_uf_sigla
            ELSE raw_uf_nome
        END AS nome_uf,
        data_inicio_vigencia,
        data_fim_vigencia,
        data_publicacao,
        data_ultima_liberacao,
        DATE_FORMAT(COALESCE(data_inicio_vigencia, TRY_TO_DATE(_extraction_date, 'yyyy-MM-dd')), 'yyyy-MM') AS ano_mes,
        valor_global_brl,
        valor_liberado_brl,
        valor_contrapartida_brl,
        _extraction_date,
        _ingested_at_utc,
        _run_id
    FROM base
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY id_convenio
        ORDER BY _ingested_at_utc DESC, _extraction_date DESC
    ) = 1
)
SELECT
    id_convenio,
    numero_convenio,
    situacao,
    tipo_instrumento,
    objeto,
    documento_convenente,
    tipo_pessoa_convenente,
    nome_convenente,
    codigo_orgao,
    nome_orgao,
    codigo_orgao_maximo,
    nome_orgao_maximo,
    codigo_municipio_ibge,
    nome_municipio,
    sigla_uf,
    nome_uf,
    data_inicio_vigencia,
    data_fim_vigencia,
    data_publicacao,
    data_ultima_liberacao,
    ano_mes,
    valor_global_brl,
    valor_liberado_brl,
    valor_contrapartida_brl,
    SHA2(
        TO_JSON(
            NAMED_STRUCT(
                'id_convenio', id_convenio,
                'situacao', situacao,
                'sigla_uf', sigla_uf,
                'valor_global_brl', valor_global_brl,
                'valor_liberado_brl', valor_liberado_brl,
                'valor_contrapartida_brl', valor_contrapartida_brl,
                'data_fim_vigencia', data_fim_vigencia
            )
        ),
        256
    ) AS _record_hash,
    _run_id AS _last_run_id,
    CURRENT_TIMESTAMP() AS _silver_updated_at
FROM normalized
