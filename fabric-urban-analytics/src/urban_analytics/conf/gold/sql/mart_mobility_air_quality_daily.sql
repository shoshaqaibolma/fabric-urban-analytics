-- Day x borough: taxi demand vs pollution vs weather -> answers "how does traffic intensity relate to air quality?"
WITH taxi AS (
  SELECT f.date_key, f.date, z.borough,
         sum(f.trip_count) AS taxi_trips, sum(f.total_amount_usd) AS taxi_revenue_usd,
         sum(f.total_distance_mi) AS taxi_distance_mi
  FROM {{ gold.fact_taxi_daily }} f
  JOIN {{ gold.dim_zone }} z ON z.location_id = f.pu_location_id
  WHERE z.borough IN ('Manhattan', 'Brooklyn', 'Queens', 'Bronx', 'Staten Island')
  GROUP BY f.date_key, f.date, z.borough
),
aq AS (
  SELECT date_key, borough,
         avg(CASE WHEN parameter = 'pm25' THEN avg_value END) AS pm25_avg_ugm3,
         max(CASE WHEN parameter = 'pm25' THEN max_value END) AS pm25_max_ugm3,
         avg(CASE WHEN parameter = 'no2'  THEN avg_value END) AS no2_avg_ppb,
         avg(CASE WHEN parameter = 'o3'   THEN avg_value END) AS o3_avg_ppb,
         max(CASE WHEN parameter = 'pm25' THEN CAST(exceeds_who_guideline AS INT) END) = 1 AS pm25_exceeds_who
  FROM {{ gold.fact_air_quality_daily }}
  GROUP BY date_key, borough
)
SELECT
  t.date_key, t.date, t.borough,
  t.taxi_trips, t.taxi_revenue_usd, t.taxi_distance_mi,
  aq.pm25_avg_ugm3, aq.pm25_max_ugm3, aq.no2_avg_ppb, aq.o3_avg_ppb, aq.pm25_exceeds_who,
  w.avg_temperature_c, w.total_precipitation_mm, w.avg_wind_speed_kmh, w.dominant_weather_category
FROM taxi t
LEFT JOIN aq ON aq.date_key = t.date_key AND aq.borough = t.borough
LEFT JOIN {{ gold.fact_weather_daily }} w ON w.date_key = t.date_key AND w.borough = t.borough
