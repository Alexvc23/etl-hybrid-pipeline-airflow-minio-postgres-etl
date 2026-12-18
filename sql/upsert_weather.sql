-- Expects session-scoped temp table:
-- CREATE TEMP TABLE staging_weather_hourly
--     (LIKE raw.weather_hourly INCLUDING DEFAULTS) ON COMMIT DROP;
INSERT INTO raw.weather_hourly (
    record_id,
    city,
    observation_time,
    partition_date,
    temperature_2m,
    relative_humidity_2m,
    precipitation,
    wind_speed_10m,
    ingested_at
)
SELECT
    record_id,
    city,
    observation_time,
    partition_date,
    temperature_2m,
    relative_humidity_2m,
    precipitation,
    wind_speed_10m,
    NOW()
FROM staging_weather_hourly
ON CONFLICT (record_id) DO UPDATE SET
    city = EXCLUDED.city,
    observation_time = EXCLUDED.observation_time,
    partition_date = EXCLUDED.partition_date,
    temperature_2m = EXCLUDED.temperature_2m,
    relative_humidity_2m = EXCLUDED.relative_humidity_2m,
    precipitation = EXCLUDED.precipitation,
    wind_speed_10m = EXCLUDED.wind_speed_10m,
    ingested_at = NOW();
