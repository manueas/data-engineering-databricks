WITH emendas_agg AS (
    SELECT
        sigla_uf,
        ano,
        COALESCE(NULLIF(TRIM(funcao), ''), 'NÃO INFORMADA') AS tema_funcao,
        COUNT(*) AS qtd_emendas,
        CAST(SUM(valor_empenhado_brl) AS DECIMAL(18, 2)) AS total_empenhado_emendas_brl,
        CAST(SUM(valor_pago_brl) AS DECIMAL(18, 2)) AS total_pago_emendas_brl
    FROM IDENTIFIER(:catalog || '.' || :schema_gold_staging || '.fct_emendas')
    GROUP BY sigla_uf, ano, COALESCE(NULLIF(TRIM(funcao), ''), 'NÃO INFORMADA')
),
convenios_agg AS (
    SELECT
        c.sigla_uf,
        CAST(SUBSTR(c.ano_mes, 1, 4) AS INT) AS ano,
        CASE
            WHEN LOWER(COALESCE(o.nome_orgao_maximo, '')) LIKE '%saúde%' THEN 'Saúde'
            WHEN LOWER(COALESCE(o.nome_orgao_maximo, '')) LIKE '%educação%' THEN 'Educação'
            WHEN LOWER(COALESCE(o.nome_orgao_maximo, '')) LIKE '%cidades%' THEN 'Urbanismo'
            WHEN LOWER(COALESCE(o.nome_orgao_maximo, '')) LIKE '%agricultura%' THEN 'Agricultura'
            WHEN LOWER(COALESCE(o.nome_orgao_maximo, '')) LIKE '%desenvolvimento agrário%' THEN 'Organização agrária'
            WHEN LOWER(COALESCE(o.nome_orgao_maximo, '')) LIKE '%assistência social%' THEN 'Assistência social'
            WHEN LOWER(COALESCE(o.nome_orgao_maximo, '')) LIKE '%defesa%' THEN 'Defesa nacional'
            WHEN LOWER(COALESCE(o.nome_orgao_maximo, '')) LIKE '%justiça%' OR LOWER(COALESCE(o.nome_orgao_maximo, '')) LIKE '%segurança%' THEN 'Segurança pública'
            WHEN LOWER(COALESCE(o.nome_orgao_maximo, '')) LIKE '%meio ambiente%' THEN 'Gestão ambiental'
            WHEN LOWER(COALESCE(o.nome_orgao_maximo, '')) LIKE '%cultura%' THEN 'Cultura'
            WHEN LOWER(COALESCE(o.nome_orgao_maximo, '')) LIKE '%esporte%' THEN 'Desporto e lazer'
            WHEN LOWER(COALESCE(o.nome_orgao_maximo, '')) LIKE '%ciência%' THEN 'Ciência e tecnologia'
            WHEN LOWER(COALESCE(o.nome_orgao_maximo, '')) LIKE '%turismo%' THEN 'Comércio e serviços'
            WHEN LOWER(COALESCE(o.nome_orgao_maximo, '')) LIKE '%integração%' OR LOWER(COALESCE(o.nome_orgao_maximo, '')) LIKE '%desenvolvimento regional%' THEN 'Urbanismo'
            ELSE 'OUTRAS FUNÇÕES'
        END AS tema_funcao,
        COUNT(*) AS qtd_convenios,
        CAST(SUM(c.valor_global_brl) AS DECIMAL(18, 2)) AS total_global_convenios_brl,
        CAST(SUM(c.valor_liberado_brl) AS DECIMAL(18, 2)) AS total_liberado_convenios_brl
    FROM IDENTIFIER(:catalog || '.' || :schema_gold_staging || '.fct_convenios') c
    LEFT JOIN IDENTIFIER(:catalog || '.' || :schema_gold_staging || '.dim_orgao') o
        ON c.sk_orgao = o.sk_orgao
    GROUP BY
        c.sigla_uf,
        CAST(SUBSTR(c.ano_mes, 1, 4) AS INT),
        CASE
            WHEN LOWER(COALESCE(o.nome_orgao_maximo, '')) LIKE '%saúde%' THEN 'Saúde'
            WHEN LOWER(COALESCE(o.nome_orgao_maximo, '')) LIKE '%educação%' THEN 'Educação'
            WHEN LOWER(COALESCE(o.nome_orgao_maximo, '')) LIKE '%cidades%' THEN 'Urbanismo'
            WHEN LOWER(COALESCE(o.nome_orgao_maximo, '')) LIKE '%agricultura%' THEN 'Agricultura'
            WHEN LOWER(COALESCE(o.nome_orgao_maximo, '')) LIKE '%desenvolvimento agrário%' THEN 'Organização agrária'
            WHEN LOWER(COALESCE(o.nome_orgao_maximo, '')) LIKE '%assistência social%' THEN 'Assistência social'
            WHEN LOWER(COALESCE(o.nome_orgao_maximo, '')) LIKE '%defesa%' THEN 'Defesa nacional'
            WHEN LOWER(COALESCE(o.nome_orgao_maximo, '')) LIKE '%justiça%' OR LOWER(COALESCE(o.nome_orgao_maximo, '')) LIKE '%segurança%' THEN 'Segurança pública'
            WHEN LOWER(COALESCE(o.nome_orgao_maximo, '')) LIKE '%meio ambiente%' THEN 'Gestão ambiental'
            WHEN LOWER(COALESCE(o.nome_orgao_maximo, '')) LIKE '%cultura%' THEN 'Cultura'
            WHEN LOWER(COALESCE(o.nome_orgao_maximo, '')) LIKE '%esporte%' THEN 'Desporto e lazer'
            WHEN LOWER(COALESCE(o.nome_orgao_maximo, '')) LIKE '%ciência%' THEN 'Ciência e tecnologia'
            WHEN LOWER(COALESCE(o.nome_orgao_maximo, '')) LIKE '%turismo%' THEN 'Comércio e serviços'
            WHEN LOWER(COALESCE(o.nome_orgao_maximo, '')) LIKE '%integração%' OR LOWER(COALESCE(o.nome_orgao_maximo, '')) LIKE '%desenvolvimento regional%' THEN 'Urbanismo'
            ELSE 'OUTRAS FUNÇÕES'
        END
),
geografia_uf AS (
    SELECT
        sigla_uf,
        MAX(nome_regiao) AS nome_regiao,
        MAX(tipo_entidade_geografica) AS tipo_escopo_geografico
    FROM IDENTIFIER(:catalog || '.' || :schema_gold_staging || '.dim_geografia')
    GROUP BY sigla_uf
),
macro_uf_ano AS (
    SELECT
        sigla_uf,
        CAST(SUBSTR(ano_mes, 1, 4) AS INT) AS ano,
        CAST(AVG(ipca_mensal_pct) AS DECIMAL(10, 4)) AS ipca_medio_anual_pct,
        CAST(AVG(desvio_focus_ipca_pp) AS DECIMAL(10, 4)) AS desvio_focus_medio_pp
    FROM IDENTIFIER(:catalog || '.' || :schema_gold_staging || '.dim_macro_mensal')
    GROUP BY sigla_uf, CAST(SUBSTR(ano_mes, 1, 4) AS INT)
),
combinado AS (
    SELECT
        COALESCE(e.sigla_uf, c.sigla_uf) AS sigla_uf,
        COALESCE(e.ano, c.ano) AS ano,
        COALESCE(e.tema_funcao, c.tema_funcao) AS tema_funcao,
        COALESCE(e.qtd_emendas, 0) AS qtd_emendas,
        COALESCE(e.total_empenhado_emendas_brl, CAST(0.00 AS DECIMAL(18, 2))) AS total_empenhado_emendas_brl,
        COALESCE(e.total_pago_emendas_brl, CAST(0.00 AS DECIMAL(18, 2))) AS total_pago_emendas_brl,
        COALESCE(c.qtd_convenios, 0) AS qtd_convenios,
        COALESCE(c.total_global_convenios_brl, CAST(0.00 AS DECIMAL(18, 2))) AS total_global_convenios_brl,
        COALESCE(c.total_liberado_convenios_brl, CAST(0.00 AS DECIMAL(18, 2))) AS total_liberado_convenios_brl,
        CASE
            WHEN COALESCE(c.total_liberado_convenios_brl, 0) > 0
                THEN CAST(COALESCE(e.total_pago_emendas_brl, 0) / c.total_liberado_convenios_brl AS DECIMAL(10, 4))
            ELSE CAST(NULL AS DECIMAL(10, 4))
        END AS ratio_emendas_sobre_convenios
    FROM emendas_agg e
    FULL OUTER JOIN convenios_agg c
        ON e.sigla_uf = c.sigla_uf
        AND e.ano = c.ano
        AND e.tema_funcao = c.tema_funcao
)
SELECT
    cmb.sigla_uf,
    COALESCE(
        g.nome_regiao,
        CASE
            WHEN cmb.sigla_uf = 'BR' THEN 'Nacional'
            WHEN cmb.sigla_uf = 'EX' THEN 'Exterior'
            WHEN cmb.sigla_uf = 'RG' THEN 'Regional'
            ELSE 'Não Informada'
        END
    ) AS nome_regiao,
    COALESCE(
        g.tipo_escopo_geografico,
        CASE
            WHEN cmb.sigla_uf = 'BR' THEN 'NACIONAL'
            WHEN cmb.sigla_uf = 'EX' THEN 'EXTERIOR'
            WHEN cmb.sigla_uf = 'RG' THEN 'REGIONAL'
            WHEN cmb.sigla_uf = 'NI' THEN 'NAO_INFORMADO'
            ELSE 'UF'
        END
    ) AS tipo_escopo_geografico,
    cmb.ano,
    cmb.tema_funcao,
    cmb.qtd_emendas,
    cmb.total_empenhado_emendas_brl,
    cmb.total_pago_emendas_brl,
    cmb.qtd_convenios,
    cmb.total_global_convenios_brl,
    cmb.total_liberado_convenios_brl,
    cmb.ratio_emendas_sobre_convenios,
    m.ipca_medio_anual_pct,
    m.desvio_focus_medio_pp,
    CURRENT_TIMESTAMP() AS _gold_updated_at
FROM combinado cmb
LEFT JOIN geografia_uf g
    ON cmb.sigla_uf = g.sigla_uf
LEFT JOIN macro_uf_ano m
    ON cmb.sigla_uf = m.sigla_uf
    AND cmb.ano = m.ano
