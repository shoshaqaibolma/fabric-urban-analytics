SELECT
  location_id,
  max_by(location_name, measured_at_utc)                     AS location_name,
  avg(latitude)                                              AS latitude,
  avg(longitude)                                             AS longitude,
  max_by(borough, measured_at_utc)                           AS borough,
  max_by(borough_distance_km, measured_at_utc)               AS distance_to_borough_centroid_km,
  concat_ws(',', sort_array(collect_set(parameter)))         AS parameters,
  min(measured_at)                                           AS first_measurement_at,
  max(measured_at)                                           AS last_measurement_at
FROM {{ silver.air_quality_measurements }}
GROUP BY location_id
