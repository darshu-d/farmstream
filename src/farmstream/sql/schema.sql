-- FarmStream schema for TimescaleDB.
CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE TABLE IF NOT EXISTS readings (
    time          timestamptz NOT NULL,
    sensor_id     text        NOT NULL,
    farm_id       text        NOT NULL,
    soil_moisture real        NOT NULL,
    temperature   real        NOT NULL,
    humidity      real        NOT NULL,
    ph            real        NOT NULL,
    -- Makes replays from Kafka idempotent (at-least-once delivery + dedupe = effectively once).
    PRIMARY KEY (sensor_id, time)
);
SELECT create_hypertable('readings', by_range('time', INTERVAL '1 hour'), if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS readings_farm_time_idx ON readings (farm_id, time DESC);

-- Native compression for chunks older than a day, segmented by sensor.
ALTER TABLE readings SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'sensor_id, farm_id',
    timescaledb.compress_orderby = 'time DESC'
);
SELECT add_compression_policy('readings', INTERVAL '1 day', if_not_exists => TRUE);
SELECT add_retention_policy('readings', INTERVAL '30 days', if_not_exists => TRUE);

-- 1-minute rollups per sensor. materialized_only = false gives real-time aggregation:
-- the most recent, not yet materialized minutes are computed on the fly from raw rows.
CREATE MATERIALIZED VIEW IF NOT EXISTS readings_1m
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT time_bucket(INTERVAL '1 minute', time) AS bucket,
       sensor_id,
       farm_id,
       count(*)            AS samples,
       avg(soil_moisture)  AS soil_moisture_avg,
       min(soil_moisture)  AS soil_moisture_min,
       max(soil_moisture)  AS soil_moisture_max,
       avg(temperature)    AS temperature_avg,
       min(temperature)    AS temperature_min,
       max(temperature)    AS temperature_max,
       avg(humidity)       AS humidity_avg,
       avg(ph)             AS ph_avg
FROM readings
GROUP BY bucket, sensor_id, farm_id
WITH NO DATA;

SELECT add_continuous_aggregate_policy('readings_1m',
    start_offset => INTERVAL '2 hours',
    end_offset => INTERVAL '1 minute',
    schedule_interval => INTERVAL '1 minute',
    if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS readings_1m_farm_bucket_idx ON readings_1m (farm_id, bucket DESC);

-- Hierarchical aggregate: hourly per farm, built on top of the 1-minute view.
CREATE MATERIALIZED VIEW IF NOT EXISTS farm_readings_1h
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT time_bucket(INTERVAL '1 hour', bucket) AS bucket,
       farm_id,
       sum(samples)                                         AS samples,
       sum(soil_moisture_avg * samples) / sum(samples)      AS soil_moisture_avg,
       sum(temperature_avg * samples) / sum(samples)        AS temperature_avg,
       sum(humidity_avg * samples) / sum(samples)           AS humidity_avg,
       sum(ph_avg * samples) / sum(samples)                 AS ph_avg
FROM readings_1m
GROUP BY 1, farm_id
WITH NO DATA;

SELECT add_continuous_aggregate_policy('farm_readings_1h',
    start_offset => INTERVAL '1 day',
    end_offset => INTERVAL '1 hour',
    schedule_interval => INTERVAL '15 minutes',
    if_not_exists => TRUE);

CREATE TABLE IF NOT EXISTS alerts (
    id        bigserial,
    time      timestamptz NOT NULL,
    sensor_id text        NOT NULL,
    farm_id   text        NOT NULL,
    metric    text        NOT NULL,
    value     real        NOT NULL,
    mean      real        NOT NULL,
    std       real        NOT NULL,
    zscore    real        NOT NULL,
    PRIMARY KEY (id, time)
);
SELECT create_hypertable('alerts', by_range('time', INTERVAL '1 day'), if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS alerts_farm_time_idx ON alerts (farm_id, time DESC);
CREATE INDEX IF NOT EXISTS alerts_time_idx ON alerts (time DESC);
SELECT add_retention_policy('alerts', INTERVAL '90 days', if_not_exists => TRUE);
