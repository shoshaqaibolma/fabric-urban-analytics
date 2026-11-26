-- Grain: pickup hour x pickup borough.
SELECT
  t.pickup_date_key                                              AS date_key,
  t.pickup_date                                                  AS date,
  t.pickup_hour                                                  AS hour,
  CAST(date_trunc('HOUR', t.pickup_at) AS TIMESTAMP)             AS hour_ts,
  coalesce(z.borough, 'Unknown')                                 AS borough,
  count(*)                                                       AS trip_count,
  sum(CAST(t.total_amount AS DOUBLE))                            AS total_amount_usd,
  avg(CAST(t.fare_amount AS DOUBLE))                             AS avg_fare_usd,
  avg(t.trip_duration_min)                                       AS avg_duration_min,
  avg(t.trip_distance_mi)                                        AS avg_distance_mi,
  avg(t.trip_distance_mi / nullif(t.trip_duration_min / 60.0, 0)) AS avg_speed_mph
FROM {{ silver.taxi_trips }} t
LEFT JOIN {{ gold.dim_zone }} z ON z.location_id = t.pu_location_id
GROUP BY t.pickup_date_key, t.pickup_date, t.pickup_hour, date_trunc('HOUR', t.pickup_at), coalesce(z.borough, 'Unknown')
