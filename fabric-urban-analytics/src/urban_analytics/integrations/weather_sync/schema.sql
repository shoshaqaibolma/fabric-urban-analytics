-- TimescaleDB schema for the enriched weather x mobility x air quality time series.
-- Applied idempotently by the sync job on start-up. Works on plain PostgreSQL as well
-- (hypertable / continuous aggregate / policies are skipped when the extension is missing).

CREATE TABLE IF NOT EXISTS weather_mobility_hourly (
    time                    TIMESTAMPTZ      NOT NULL,   -- start of the hour (from NYC local time)
    borough                 TEXT             NOT NULL,
    hour                    SMALLINT,
    day_of_week             SMALLINT,                    -- ISO, Monday = 1
    temperature_c           DOUBLE PRECISION,
    apparent_temperature_c  DOUBLE PRECISION,
    relative_humidity_pct   DOUBLE PRECISION,
    precipitation_mm        DOUBLE PRECISION,
    precipitation_3h_mm     DOUBLE PRECISION,
    snowfall_cm             DOUBLE PRECISION,
    wind_speed_kmh          DOUBLE PRECISION,
    wind_gusts_kmh          DOUBLE PRECISION,
    cloud_cover_pct         DOUBLE PRECISION,
    surface_pressure_hpa    DOUBLE PRECISION,
    weather_code            SMALLINT,
    weather_category        TEXT,
    temperature_band        TEXT,
    is_precipitating        BOOLEAN,
    temp_change_24h_c       DOUBLE PRECISION,
    taxi_trips              BIGINT,
    taxi_revenue_usd        DOUBLE PRECISION,
    avg_fare_usd            DOUBLE PRECISION,
    avg_trip_duration_min   DOUBLE PRECISION,
    demand_index            DOUBLE PRECISION,
    pm25_ugm3               DOUBLE PRECISION,
    no2_ppb                 DOUBLE PRECISION,
    o3_ppb                  DOUBLE PRECISION,
    synced_at               TIMESTAMPTZ      NOT NULL DEFAULT now(),
    PRIMARY KEY (time, borough)
);

CREATE TABLE IF NOT EXISTS sync_runs (
    id            BIGSERIAL PRIMARY KEY,
    job           TEXT        NOT NULL,
    started_at    TIMESTAMPTZ NOT NULL,
    finished_at   TIMESTAMPTZ,
    status        TEXT        NOT NULL,
    rows_read     BIGINT,
    rows_upserted BIGINT,
    watermark     TIMESTAMPTZ,
    message       TEXT
);
