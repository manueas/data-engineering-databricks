WITH bounds AS (
    SELECT
        LEAST(
            COALESCE(MIN(data_inicio_vigencia), DATE '2010-01-01'),
            DATE '2010-01-01'
        ) AS min_date,
        GREATEST(
            COALESCE(MAX(data_fim_vigencia), ADD_MONTHS(CURRENT_DATE(), 24)),
            ADD_MONTHS(CURRENT_DATE(), 24)
        ) AS max_date
    FROM IDENTIFIER(:catalog || '.' || :schema_silver || '.convenios')
),
calendar AS (
    SELECT EXPLODE(SEQUENCE(min_date, max_date, INTERVAL 1 DAY)) AS data_calendario
    FROM bounds
)
SELECT
    CAST(DATE_FORMAT(data_calendario, 'yyyyMMdd') AS INT) AS sk_tempo,
    data_calendario,
    YEAR(data_calendario) AS ano,
    CASE WHEN MONTH(data_calendario) <= 6 THEN 1 ELSE 2 END AS semestre,
    QUARTER(data_calendario) AS trimestre,
    MONTH(data_calendario) AS mes,
    CASE MONTH(data_calendario)
        WHEN 1 THEN 'Janeiro' WHEN 2 THEN 'Fevereiro' WHEN 3 THEN 'Março'
        WHEN 4 THEN 'Abril' WHEN 5 THEN 'Maio' WHEN 6 THEN 'Junho'
        WHEN 7 THEN 'Julho' WHEN 8 THEN 'Agosto' WHEN 9 THEN 'Setembro'
        WHEN 10 THEN 'Outubro' WHEN 11 THEN 'Novembro' ELSE 'Dezembro'
    END AS nome_mes,
    DAY(data_calendario) AS dia,
    DAYOFWEEK(data_calendario) AS dia_semana_num,
    DATE_FORMAT(data_calendario, 'yyyy-MM') AS ano_mes,
    DAYOFWEEK(data_calendario) IN (1, 7) AS eh_fim_de_semana,
    CURRENT_TIMESTAMP() AS _gold_updated_at
FROM calendar
