-- Monthly revenue in USD vs EUR. fx_effect_eur isolates the currency impact: the difference between EUR
-- revenue at actual daily rates and EUR revenue at the average rate over the whole analysed period.
WITH m AS (
  SELECT
    year_month,
    min(date)                                              AS month_start,
    sum(trip_count)                                        AS trip_count,
    sum(total_amount_usd)                                  AS revenue_usd,
    sum(total_amount_eur)                                  AS revenue_eur,
    sum(total_amount_usd) / sum(trip_count)                AS avg_revenue_per_trip_usd,
    sum(total_amount_eur) / sum(trip_count)                AS avg_revenue_per_trip_eur
  FROM {{ gold.fact_taxi_daily }}
  GROUP BY year_month
),
fx AS (
  SELECT date_format(date, 'yyyy-MM') AS year_month, avg(CAST(usd_per_eur AS DOUBLE)) AS avg_usd_per_eur
  FROM {{ gold.dim_fx }} GROUP BY date_format(date, 'yyyy-MM')
),
const_rate AS (
  SELECT avg(avg_usd_per_eur) AS period_avg_usd_per_eur FROM fx WHERE year_month IN (SELECT year_month FROM m)
),
gdp AS (
  SELECT year, gdp_usd FROM {{ gold.dim_gdp }} WHERE country_iso3 = '{{ var.home_country_iso3 }}'
)
SELECT
  m.year_month,
  m.month_start,
  year(m.month_start)                                                  AS year,
  m.trip_count,
  m.revenue_usd,
  m.revenue_eur,
  m.avg_revenue_per_trip_usd,
  m.avg_revenue_per_trip_eur,
  fx.avg_usd_per_eur,
  m.revenue_usd / c.period_avg_usd_per_eur                             AS revenue_eur_at_constant_fx,
  m.revenue_eur - m.revenue_usd / c.period_avg_usd_per_eur             AS fx_effect_eur,
  g.gdp_usd                                                            AS us_gdp_usd,
  coalesce(g.gdp_usd, (SELECT max_by(gdp_usd, year) FROM gdp))         AS us_gdp_usd_latest_available,
  1e6 * m.revenue_usd * 12 / coalesce(g.gdp_usd, (SELECT max_by(gdp_usd, year) FROM gdp)) AS annualised_revenue_ppm_of_gdp
FROM m
LEFT JOIN fx ON fx.year_month = m.year_month
CROSS JOIN const_rate c
LEFT JOIN gdp g ON g.year = year(m.month_start)
