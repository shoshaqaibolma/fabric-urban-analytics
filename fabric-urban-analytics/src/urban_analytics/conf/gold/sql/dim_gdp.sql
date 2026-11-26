WITH pivoted AS (
  SELECT
    country_iso3,
    max(country_name)                                                     AS country_name,
    year,
    max(CASE WHEN indicator_id = 'NY.GDP.MKTP.CD' THEN value END)         AS gdp_usd,
    max(CASE WHEN indicator_id = 'NY.GDP.PCAP.CD' THEN value END)         AS gdp_per_capita_usd
  FROM {{ silver.gdp_annual }}
  GROUP BY country_iso3, year
)
SELECT
  concat(country_iso3, '-', CAST(year AS STRING))                         AS gdp_key,
  country_iso3,
  country_name,
  year,
  gdp_usd,
  gdp_per_capita_usd,
  100.0 * (gdp_usd / lag(gdp_usd) OVER (PARTITION BY country_iso3 ORDER BY year) - 1) AS gdp_growth_pct
FROM pivoted
