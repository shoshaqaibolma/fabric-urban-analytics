-- Plain PostgreSQL fallback: same relation name as the continuous aggregate, as a view.
CREATE OR REPLACE VIEW weather_mobility_daily AS
SELECT date_trunc('day', time AT TIME ZONE 'America/New_York') AT TIME ZONE 'America/New_York' AS day,
       borough,
       avg(temperature_c)            AS avg_temperature_c,
       min(temperature_c)            AS min_temperature_c,
       max(temperature_c)            AS max_temperature_c,
       sum(precipitation_mm)         AS precipitation_mm,
       sum(snowfall_cm)              AS snowfall_cm,
       avg(wind_speed_kmh)           AS avg_wind_speed_kmh,
       sum(taxi_trips)               AS taxi_trips,
       sum(taxi_revenue_usd)         AS taxi_revenue_usd,
       avg(pm25_ugm3)                AS avg_pm25_ugm3,
       avg(no2_ppb)                  AS avg_no2_ppb
FROM weather_mobility_hourly
GROUP BY 1, 2;
