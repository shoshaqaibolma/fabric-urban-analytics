SELECT
  location_id AS zone_key,
  location_id,
  borough,
  zone,
  service_zone,
  is_airport
FROM {{ silver.taxi_zones }}
