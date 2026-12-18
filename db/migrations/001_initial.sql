BEGIN;

CREATE TABLE IF NOT EXISTS window_aggregates (
    sensor_id text NOT NULL CHECK (btrim(sensor_id) <> ''),
    window_start timestamptz NOT NULL,
    window_end timestamptz NOT NULL,
    event_count bigint NOT NULL CHECK (event_count > 0),
    temperature_sum numeric NOT NULL CHECK (temperature_sum > '-Infinity' AND temperature_sum < 'Infinity'),
    average_temperature numeric GENERATED ALWAYS AS (temperature_sum / event_count) STORED,
    closed_at timestamptz,
    PRIMARY KEY (sensor_id, window_start),
    CHECK (isfinite(window_start) AND window_start = date_bin('30 seconds', window_start, timestamptz 'epoch')),
    CHECK (window_end = window_start + interval '30 seconds')
);

CREATE INDEX IF NOT EXISTS open_windows_by_end
    ON window_aggregates (window_end) WHERE closed_at IS NULL;

CREATE TABLE IF NOT EXISTS processed_events (
    event_id text PRIMARY KEY CHECK (btrim(event_id) <> ''),
    topic text NOT NULL CHECK (btrim(topic) <> ''),
    partition_id integer NOT NULL CHECK (partition_id >= 0),
    kafka_offset bigint NOT NULL CHECK (kafka_offset >= 0),
    processed_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (topic, partition_id, kafka_offset)
);

CREATE TABLE IF NOT EXISTS dead_letters (
    topic text NOT NULL CHECK (btrim(topic) <> ''),
    partition_id integer NOT NULL CHECK (partition_id >= 0),
    kafka_offset bigint NOT NULL CHECK (kafka_offset >= 0),
    raw_payload bytea, -- Kafka null values are distinct from empty bytes.
    failure_reason text NOT NULL CHECK (btrim(failure_reason) <> ''),
    recorded_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (topic, partition_id, kafka_offset)
);

CREATE TABLE IF NOT EXISTS late_events (
    event_id text PRIMARY KEY REFERENCES processed_events (event_id),
    sensor_id text NOT NULL CHECK (btrim(sensor_id) <> ''),
    event_timestamp timestamptz NOT NULL CHECK (isfinite(event_timestamp)),
    temperature numeric NOT NULL CHECK (temperature > '-Infinity' AND temperature < 'Infinity'),
    watermark timestamptz NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT now(),
    CHECK (watermark >= date_bin('30 seconds', event_timestamp, timestamptz 'epoch') + interval '30 seconds')
);

CREATE TABLE IF NOT EXISTS consumer_state (
    topic text NOT NULL CHECK (btrim(topic) <> ''),
    partition_id integer NOT NULL CHECK (partition_id >= 0),
    next_offset bigint NOT NULL CHECK (next_offset >= 0),
    max_event_time timestamptz CHECK (isfinite(max_event_time)),
    watermark timestamptz,
    replay_complete boolean NOT NULL DEFAULT false,
    PRIMARY KEY (topic, partition_id),
    CHECK (replay_complete OR
        (max_event_time IS NULL AND watermark IS NULL) OR
        (max_event_time IS NOT NULL AND watermark IS NOT NULL AND
         watermark = max_event_time - interval '10 seconds'))
);

COMMIT;
