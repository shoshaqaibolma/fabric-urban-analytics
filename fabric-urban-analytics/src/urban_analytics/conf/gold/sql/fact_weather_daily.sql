WITH cat AS (
  SELECT borough, observed_date, weather_category, count(*) AS hours
  FROM {{ silver.weather_hourly }}
  GROUP BY borough, observed_date, weather_category
),
dominant AS (
  SELECT borough, observed_date, max_by(weather_category, hours) AS dominant_weather_category
  FROM cat GROUP BY borough, observed_date
)
SELECT
  w.observed_date_key                          AS date_key,
  w.observed_date                              AS date,
  w.borough,
  avg(w.temperature_c)                         AS avg_temperature_c,
  min(w.temperature_c)                         AS min_temperature_c,
  max(w.temperature_c)                         AS max_temperature_c,
  avg(w.apparent_temperature_c)                AS avg_apparent_temperature_c,
  avg(w.relative_humidity_pct)                 AS avg_relative_humidity_pct,
  sum(w.precipitation_mm)                      AS total_precipitation_mm,
  sum(w.snowfall_cm)                           AS total_snowfall_cm,
  sum(CASE WHEN w.is_precipitating THEN 1 ELSE 0 END) AS precipitation_hours,
  avg(w.wind_speed_kmh)                        AS avg_wind_speed_kmh,
  max(w.wind_gusts_kmh)                        AS max_wind_gust_kmh,
  avg(w.cloud_cover_pct)                       AS avg_cloud_cover_pct,
  max(d.dominant_weather_category)             AS dominant_weather_category
FROM {{ silver.weather_hourly }} w
LEFT JOIN dominant d ON d.borough = w.borough AND d.observed_date = w.observed_date
GROUP BY w.observed_date_key, w.observed_date, w.borough
