-- Grain: pickup date x pickup zone. Revenue converted to EUR with the (forward-filled) ECB rate of the day.
WITH daily AS (
  SELECT
    pickup_date_key                                      AS date_key,
    pickup_date                                          AS date,
    pickup_year_month                                    AS year_month,
    pu_location_id,
    count(*)                                             AS trip_count,
    sum(coalesce(passenger_count, 0))                    AS passenger_count,
    sum(trip_distance_mi)                                AS total_distance_mi,
    sum(CAST(fare_amount AS DOUBLE))                     AS total_fare_usd,
    sum(CAST(tip_amount AS DOUBLE))                      AS total_tip_usd,
    sum(CAST(total_amount AS DOUBLE))                    AS total_amount_usd,
    avg(CAST(fare_amount AS DOUBLE))                     AS avg_fare_usd,
    avg(trip_distance_mi)                                AS avg_distance_mi,
    avg(trip_duration_min)                               AS avg_duration_min,
    sum(CASE WHEN payment_type = 1 THEN 1 ELSE 0 END)    AS card_trip_count,
    sum(CASE WHEN CAST(airport_fee AS DOUBLE) > 0 THEN 1 ELSE 0 END) AS airport_trip_count
  FROM {{ silver.taxi_trips }}
  GROUP BY pickup_date_key, pickup_date, pickup_year_month, pu_location_id
)
SELECT
  d.*,
  CAST(fx.usd_per_eur AS DOUBLE)                               AS usd_per_eur,
  d.total_amount_usd * CAST(fx.eur_per_usd AS DOUBLE)          AS total_amount_eur,
  d.total_fare_usd   * CAST(fx.eur_per_usd AS DOUBLE)          AS total_fare_eur,
  d.avg_fare_usd     * CAST(fx.eur_per_usd AS DOUBLE)          AS avg_fare_eur
FROM daily d
LEFT JOIN {{ gold.dim_fx }} fx ON fx.date_key = d.date_key
