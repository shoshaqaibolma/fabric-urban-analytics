-- One row per calendar day from the first ECB observation until today. The ECB publishes no
-- reference rate on weekends / TARGET holidays, so the last published rate is carried forward.
WITH fx AS (
  SELECT rate_date, CAST(rate AS DOUBLE) AS rate
  FROM {{ silver.fx_rates_daily }}
  WHERE base_currency = 'EUR' AND quote_currency = 'USD'
),
cal AS (
  SELECT d.date_key, d.date
  FROM {{ gold.dim_date }} d
  WHERE d.date >= (SELECT min(rate_date) FROM fx) AND d.date <= current_date()
),
joined AS (
  SELECT c.date_key, c.date, fx.rate, fx.rate_date
  FROM cal c LEFT JOIN fx ON fx.rate_date = c.date
),
filled AS (
  SELECT
    date_key, date,
    last_value(rate, true)      OVER (ORDER BY date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS usd_per_eur,
    last_value(rate_date, true) OVER (ORDER BY date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS rate_source_date,
    rate IS NOT NULL AS is_published_rate
  FROM joined
)
SELECT
  date_key,
  date,
  'EUR'                                      AS base_currency,
  'USD'                                      AS quote_currency,
  CAST(usd_per_eur AS DECIMAL(18, 6))        AS usd_per_eur,
  CAST(1.0 / usd_per_eur AS DECIMAL(18, 6))  AS eur_per_usd,
  rate_source_date,
  is_published_rate
FROM filled
