-- Grain: date x station x parameter. WHO 2021 24-hour guidelines: PM2.5 15 µg/m³, NO2 25 µg/m³ (~13.3 ppb),
-- O3 (8h) 100 µg/m³ (~51 ppb, applied to the daily mean as an indicative threshold).
WITH daily AS (
  SELECT
    measured_date_key                 AS date_key,
    measured_date                     AS date,
    location_id,
    max(borough)                      AS borough,
    parameter,
    max(units_std)                    AS units,
    avg(value_std)                    AS avg_value,
    min(value_std)                    AS min_value,
    max(value_std)                    AS max_value,
    percentile_approx(value_std, 0.95) AS p95_value,
    count(*)                          AS measurement_hours
  FROM {{ silver.air_quality_measurements }}
  GROUP BY measured_date_key, measured_date, location_id, parameter
)
SELECT
  d.*,
  CASE parameter WHEN 'pm25' THEN 15.0 WHEN 'no2' THEN 13.3 WHEN 'o3' THEN 51.0 END        AS who_guideline,
  avg_value > CASE parameter WHEN 'pm25' THEN 15.0 WHEN 'no2' THEN 13.3 WHEN 'o3' THEN 51.0 END AS exceeds_who_guideline
FROM daily d
