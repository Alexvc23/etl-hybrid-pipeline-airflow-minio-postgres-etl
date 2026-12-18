CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.weather_hourly (
    record_id VARCHAR(128) PRIMARY KEY,
    city VARCHAR(64) NOT NULL,
    observation_time TIMESTAMPTZ NOT NULL,
    partition_date DATE NOT NULL,
    temperature_2m DOUBLE PRECISION,
    relative_humidity_2m DOUBLE PRECISION,
    precipitation DOUBLE PRECISION,
    wind_speed_10m DOUBLE PRECISION,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_weather_hourly_partition_date
    ON raw.weather_hourly (partition_date);
