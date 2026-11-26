-- EXTENSION: hourly weather per borough, enriched with taxi demand and air quality + rolling features.
-- This is the feed for the external TimescaleDB sync job / Grafana dashboard.
WITH taxi AS (
  SELECT borough, hour_ts, trip_count, total_amount_usd, avg_fare_usd, avg_duration_min
  FROM {{ gold.fact_taxi_hourly }}
),
taxi_coverage AS (
  SELECT min(hour_ts) AS lo, max(hour_ts) AS hi FROM taxi
),
aq AS (
  SELECT borough, CAST(date_trunc('HOUR', measured_at) AS TIMESTAMP) AS hour_ts,
         avg(CASE WHEN parameter = 'pm25' THEN value_std END) AS pm25_ugm3,
         avg(CASE WHEN parameter = 'no2'  THEN value_std END) AS no2_ppb,
         avg(CASE WHEN parameter = 'o3'   THEN value_std END) AS o3_ppb
  FROM {{ silver.air_quality_measurements }}
  GROUP BY borough, date_trunc('HOUR', measured_at)
),
base AS (
  SELECT
    w.observed_at, w.borough, w.observed_date_key AS date_key, w.observed_hour AS hour, w.observed_dow AS day_of_week,
    w.temperature_c, w.apparent_temperature_c, w.relative_humidity_pct, w.precipitation_mm, w.snowfall_cm,
    w.wind_speed_kmh, w.wind_gusts_kmh, w.cloud_cover_pct, w.surface_pressure_hpa, w.weather_code,
    w.weather_category, w.temperature_band, w.is_precipitating,
    CASE WHEN w.observed_at BETWEEN c.lo AND c.hi THEN coalesce(t.trip_count, 0) END AS taxi_trips,
    t.total_amount_usd AS taxi_revenue_usd, t.avg_fare_usd, t.avg_duration_min AS avg_trip_duration_min,
    aq.pm25_ugm3, aq.no2_ppb, aq.o3_ppb
  FROM {{ silver.weather_hourly }} w
  CROSS JOIN taxi_coverage c
  LEFT JOIN taxi t ON t.borough = w.borough AND t.hour_ts = w.observed_at
  LEFT JOIN aq ON aq.borough = w.borough AND aq.hour_ts = w.observed_at
)
SELECT
  *,
  sum(precipitation_mm) OVER (PARTITION BY borough ORDER BY observed_at ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS precipitation_3h_mm,
  temperature_c - lag(temperature_c, 24) OVER (PARTITION BY borough ORDER BY observed_at)                     AS temp_change_24h_c,
  -- demand index: trips relative to the borough's typical demand for the same hour-of-week (1.0 = typical)
  taxi_trips / nullif(avg(taxi_trips) OVER (PARTITION BY borough, day_of_week, hour), 0)                       AS demand_index
FROM base
