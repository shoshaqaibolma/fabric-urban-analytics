-- TimescaleDB-only objects (executed when the extension is available).
SELECT create_hypertable('weather_mobility_hourly', 'time', chunk_time_interval => INTERVAL '30 days',
                         if_not_exists => TRUE, migrate_data => TRUE);

CREATE MATERIALIZED VIEW IF NOT EXISTS weather_mobility_daily
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 day', time, 'America/New_York') AS day,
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
GROUP BY 1, 2
WITH NO DATA;

SELECT add_continuous_aggregate_policy('weather_mobility_daily', start_offset => INTERVAL '120 days',
                                       end_offset => INTERVAL '1 hour', schedule_interval => INTERVAL '1 hour',
                                       if_not_exists => TRUE);
ALTER TABLE weather_mobility_hourly SET (timescaledb.compress, timescaledb.compress_segmentby = 'borough');
SELECT add_compression_policy('weather_mobility_hourly', INTERVAL '180 days', if_not_exists => TRUE);
