CREATE DATABASE IF NOT EXISTS staging;
CREATE DATABASE IF NOT EXISTS storage;
CREATE DATABASE IF NOT EXISTS data_marts;

DROP TABLE IF EXISTS staging.safeleak_queue;

CREATE TABLE staging.safeleak_queue
(
    timestamp Nullable(String),
    total_residual_current Nullable(String),
    total_power Nullable(String),
    branch_1_power Nullable(String),
    branch_1_current Nullable(String),
    branch_2_power Nullable(String),
    branch_2_current Nullable(String),
    branch_3_power Nullable(String),
    branch_3_current Nullable(String),
    branch_4_power Nullable(String),
    branch_4_current Nullable(String),
    branch_5_power Nullable(String),
    branch_5_current Nullable(String),
    branch_6_power Nullable(String),
    branch_6_current Nullable(String),
    branch_7_power Nullable(String),
    branch_7_current Nullable(String),
    branch_8_power Nullable(String),
    branch_8_current Nullable(String),
    branch_9_power Nullable(String),
    branch_9_current Nullable(String),
    branch_10_power Nullable(String),
    branch_10_current Nullable(String),
    branch_11_power Nullable(String),
    branch_11_current Nullable(String),
    branch_12_power Nullable(String),
    branch_12_current Nullable(String),
    synthetic_variant Nullable(String),
    segment_id Nullable(String),
    entity_id Nullable(String)
)
ENGINE = Kafka
SETTINGS 
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'safeleak-rcd-topic',
    kafka_group_name = 'clickhouse_safeleak_group',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1,
    kafka_handle_error_mode = 'stream',
    kafka_flush_interval_ms = 10000,
    kafka_max_block_size = 10000;

--

DROP TABLE IF EXISTS staging.safeleak_raw;

CREATE TABLE staging.safeleak_raw
(
    timestamp Nullable(String),
    total_residual_current Nullable(String),
    total_power Nullable(String),
    branch_1_power Nullable(String),
    branch_1_current Nullable(String),
    branch_2_power Nullable(String),
    branch_2_current Nullable(String),
    branch_3_power Nullable(String),
    branch_3_current Nullable(String),
    branch_4_power Nullable(String),
    branch_4_current Nullable(String),
    branch_5_power Nullable(String),
    branch_5_current Nullable(String),
    branch_6_power Nullable(String),
    branch_6_current Nullable(String),
    branch_7_power Nullable(String),
    branch_7_current Nullable(String),
    branch_8_power Nullable(String),
    branch_8_current Nullable(String),
    branch_9_power Nullable(String),
    branch_9_current Nullable(String),
    branch_10_power Nullable(String),
    branch_10_current Nullable(String),
    branch_11_power Nullable(String),
    branch_11_current Nullable(String),
    branch_12_power Nullable(String),
    branch_12_current Nullable(String),
    synthetic_variant Nullable(String),
    segment_id Nullable(String),
    entity_id Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')) DEFAULT now64(3, 'Europe/Moscow'),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY (record_inserted_at, _partition, _offset)
TTL toDateTime(record_inserted_at) + INTERVAL 30 DAY DELETE;

--

DROP TABLE IF EXISTS staging.mv_safeleak_kafka;

CREATE MATERIALIZED VIEW staging.mv_safeleak_kafka TO staging.safeleak_raw
(
    timestamp Nullable(String),
    total_residual_current Nullable(String),
    total_power Nullable(String),
    branch_1_power Nullable(String),
    branch_1_current Nullable(String),
    branch_2_power Nullable(String),
    branch_2_current Nullable(String),
    branch_3_power Nullable(String),
    branch_3_current Nullable(String),
    branch_4_power Nullable(String),
    branch_4_current Nullable(String),
    branch_5_power Nullable(String),
    branch_5_current Nullable(String),
    branch_6_power Nullable(String),
    branch_6_current Nullable(String),
    branch_7_power Nullable(String),
    branch_7_current Nullable(String),
    branch_8_power Nullable(String),
    branch_8_current Nullable(String),
    branch_9_power Nullable(String),
    branch_9_current Nullable(String),
    branch_10_power Nullable(String),
    branch_10_current Nullable(String),
    branch_11_power Nullable(String),
    branch_11_current Nullable(String),
    branch_12_power Nullable(String),
    branch_12_current Nullable(String),
    synthetic_variant Nullable(String),
    segment_id Nullable(String),
    entity_id Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    record_inserted_at DateTime64(3, 'Europe/Moscow'),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String)
)
AS
SELECT
    timestamp, total_residual_current, total_power,
    branch_1_power, branch_1_current, branch_2_power, branch_2_current,
    branch_3_power, branch_3_current, branch_4_power, branch_4_current,
    branch_5_power, branch_5_current, branch_6_power, branch_6_current,
    branch_7_power, branch_7_current, branch_8_power, branch_8_current,
    branch_9_power, branch_9_current, branch_10_power, branch_10_current,
    branch_11_power, branch_11_current, branch_12_power, branch_12_current,
    synthetic_variant, segment_id, entity_id,
    _timestamp_ms AS _message_timestamp,
    now64(3, 'Europe/Moscow') AS record_inserted_at,
    _topic, _partition, _offset, _error, _raw_message
FROM staging.safeleak_queue;

--

DROP TABLE IF EXISTS storage.safeleak_clean;

CREATE TABLE storage.safeleak_clean
(
    event_time DateTime,
    total_residual_current Float64,
    total_power Float64,
    
    branch_1_power Float64,
    branch_1_current Float64,
    branch_2_power Float64,
    branch_2_current Float64,
    branch_3_power Float64,
    branch_3_current Float64,
    branch_4_power Float64,
    branch_4_current Float64,
    branch_5_power Float64,
    branch_5_current Float64,
    branch_6_power Float64,
    branch_6_current Float64,
    branch_7_power Float64,
    branch_7_current Float64,
    branch_8_power Float64,
    branch_8_current Float64,
    branch_9_power Float64,
    branch_9_current Float64,
    branch_10_power Float64,
    branch_10_current Float64,
    branch_11_power Float64,
    branch_11_current Float64,
    branch_12_power Float64,
    branch_12_current Float64,
    
    synthetic_variant Enum8('real' = 0, 'synthetic_v1' = 1, 'synthetic_v2' = 2),
    segment_id LowCardinality(String),
    entity_id LowCardinality(String),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (entity_id, event_time);

ALTER TABLE storage.safeleak_clean DROP INDEX IF EXISTS idx_branch_1_current;
ALTER TABLE storage.safeleak_clean
  ADD INDEX idx_branch_1_current branch_1_current TYPE minmax GRANULARITY 1;

ALTER TABLE storage.safeleak_clean DROP INDEX IF EXISTS idx_total_residual;
ALTER TABLE storage.safeleak_clean
  ADD INDEX idx_total_residual total_residual_current TYPE minmax GRANULARITY 1;

ALTER TABLE storage.safeleak_clean
ADD PROJECTION IF NOT EXISTS proj_entity_hourly (
    SELECT 
        entity_id,
        toStartOfHour(event_time) AS hour,
        avg(total_residual_current) AS avg_residual,
        max(total_power) AS max_power
    GROUP BY entity_id, toStartOfHour(event_time)
);

--

DROP TABLE IF EXISTS staging.safeleak_errors;

CREATE TABLE staging.safeleak_errors
(
    timestamp Nullable(String),
    total_residual_current Nullable(String),
    total_power Nullable(String),
    branch_1_power Nullable(String),
    branch_1_current Nullable(String),
    branch_2_power Nullable(String),
    branch_2_current Nullable(String),
    branch_3_power Nullable(String),
    branch_3_current Nullable(String),
    branch_4_power Nullable(String),
    branch_4_current Nullable(String),
    branch_5_power Nullable(String),
    branch_5_current Nullable(String),
    branch_6_power Nullable(String),
    branch_6_current Nullable(String),
    branch_7_power Nullable(String),
    branch_7_current Nullable(String),
    branch_8_power Nullable(String),
    branch_8_current Nullable(String),
    branch_9_power Nullable(String),
    branch_9_current Nullable(String),
    branch_10_power Nullable(String),
    branch_10_current Nullable(String),
    branch_11_power Nullable(String),
    branch_11_current Nullable(String),
    branch_12_power Nullable(String),
    branch_12_current Nullable(String),
    synthetic_variant Nullable(String),
    segment_id Nullable(String),
    entity_id Nullable(String),

    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String),

    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    error_reason LowCardinality(String)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY (record_inserted_at, _partition, _offset)
TTL toDateTime(record_inserted_at) + INTERVAL 30 DAY DELETE;

--

DROP VIEW IF EXISTS staging.safeleak_valid_view;

CREATE VIEW staging.safeleak_valid_view
AS
WITH 
  {inserted_at_start:DateTime64(3, 'Europe/Moscow')} as inserted_start,
  {inserted_at_end:DateTime64(3, 'Europe/Moscow')} as inserted_end,
q0 as (
  select * from staging.safeleak_raw
  where 1=1
    and record_inserted_at > inserted_start
    and record_inserted_at <= inserted_end
)
SELECT 
    toDateTime(timestamp, 'Europe/Moscow') AS event_time,
    toFloat64(total_residual_current) AS total_residual_current,
    toFloat64(total_power) AS total_power,
    toFloat64(branch_1_power) AS branch_1_power,
    toFloat64(branch_1_current) AS branch_1_current,
    toFloat64(branch_2_power) AS branch_2_power,
    toFloat64(branch_2_current) AS branch_2_current,
    toFloat64(branch_3_power) AS branch_3_power,
    toFloat64(branch_3_current) AS branch_3_current,
    toFloat64(branch_4_power) AS branch_4_power,
    toFloat64(branch_4_current) AS branch_4_current,
    toFloat64(branch_5_power) AS branch_5_power,
    toFloat64(branch_5_current) AS branch_5_current,
    toFloat64(branch_6_power) AS branch_6_power,
    toFloat64(branch_6_current) AS branch_6_current,
    toFloat64(branch_7_power) AS branch_7_power,
    toFloat64(branch_7_current) AS branch_7_current,
    toFloat64(branch_8_power) AS branch_8_power,
    toFloat64(branch_8_current) AS branch_8_current,
    toFloat64(branch_9_power) AS branch_9_power,
    toFloat64(branch_9_current) AS branch_9_current,
    toFloat64(branch_10_power) AS branch_10_power,
    toFloat64(branch_10_current) AS branch_10_current,
    toFloat64(branch_11_power) AS branch_11_power,
    toFloat64(branch_11_current) AS branch_11_current,
    toFloat64(branch_12_power) AS branch_12_power,
    toFloat64(branch_12_current) AS branch_12_current,
    multiIf(
        synthetic_variant = '0', CAST('real' AS Enum8('real' = 0, 'synthetic_v1' = 1, 'synthetic_v2' = 2)),
        synthetic_variant = '1', CAST('synthetic_v1' AS Enum8('real' = 0, 'synthetic_v1' = 1, 'synthetic_v2' = 2)),
        synthetic_variant = '2', CAST('synthetic_v2' AS Enum8('real' = 0, 'synthetic_v1' = 1, 'synthetic_v2' = 2)),
        NULL
    ) AS synthetic_variant,
    segment_id,
    entity_id,
    record_inserted_at AS raw_record_inserted_at
FROM q0 yt
WHERE 1=1
    AND NOT (
        (length(yt._error) > 0)
        OR toDateTimeOrNull(yt.timestamp, 'Europe/Moscow') IS NULL
        OR toFloat64OrNull(yt.total_power) IS NULL OR toFloat64OrNull(yt.total_power) < 0
        OR toFloat64OrNull(yt.total_residual_current) IS NULL OR toFloat64OrNull(yt.total_residual_current) < 0
        OR toFloat64OrNull(yt.branch_1_power) IS NULL OR toFloat64OrNull(yt.branch_1_power) < 0
        OR toFloat64OrNull(yt.branch_1_current) IS NULL OR toFloat64OrNull(yt.branch_1_current) < 0
        OR toFloat64OrNull(yt.branch_2_power) IS NULL OR toFloat64OrNull(yt.branch_2_power) < 0
        OR toFloat64OrNull(yt.branch_2_current) IS NULL OR toFloat64OrNull(yt.branch_2_current) < 0
        OR toFloat64OrNull(yt.branch_3_power) IS NULL OR toFloat64OrNull(yt.branch_3_power) < 0
        OR toFloat64OrNull(yt.branch_3_current) IS NULL OR toFloat64OrNull(yt.branch_3_current) < 0
        OR toFloat64OrNull(yt.branch_4_power) IS NULL OR toFloat64OrNull(yt.branch_4_power) < 0
        OR toFloat64OrNull(yt.branch_4_current) IS NULL OR toFloat64OrNull(yt.branch_4_current) < 0
        OR toFloat64OrNull(yt.branch_5_power) IS NULL OR toFloat64OrNull(yt.branch_5_power) < 0
        OR toFloat64OrNull(yt.branch_5_current) IS NULL OR toFloat64OrNull(yt.branch_5_current) < 0
        OR toFloat64OrNull(yt.branch_6_power) IS NULL OR toFloat64OrNull(yt.branch_6_power) < 0
        OR toFloat64OrNull(yt.branch_6_current) IS NULL OR toFloat64OrNull(yt.branch_6_current) < 0
        OR toFloat64OrNull(yt.branch_7_power) IS NULL OR toFloat64OrNull(yt.branch_7_power) < 0
        OR toFloat64OrNull(yt.branch_7_current) IS NULL OR toFloat64OrNull(yt.branch_7_current) < 0
        OR toFloat64OrNull(yt.branch_8_power) IS NULL OR toFloat64OrNull(yt.branch_8_power) < 0
        OR toFloat64OrNull(yt.branch_8_current) IS NULL OR toFloat64OrNull(yt.branch_8_current) < 0
        OR toFloat64OrNull(yt.branch_9_power) IS NULL OR toFloat64OrNull(yt.branch_9_power) < 0
        OR toFloat64OrNull(yt.branch_9_current) IS NULL OR toFloat64OrNull(yt.branch_9_current) < 0
        OR toFloat64OrNull(yt.branch_10_power) IS NULL OR toFloat64OrNull(yt.branch_10_power) < 0
        OR toFloat64OrNull(yt.branch_10_current) IS NULL OR toFloat64OrNull(yt.branch_10_current) < 0
        OR toFloat64OrNull(yt.branch_11_power) IS NULL OR toFloat64OrNull(yt.branch_11_power) < 0
        OR toFloat64OrNull(yt.branch_11_current) IS NULL OR toFloat64OrNull(yt.branch_11_current) < 0
        OR toFloat64OrNull(yt.branch_12_power) IS NULL OR toFloat64OrNull(yt.branch_12_power) < 0
        OR toFloat64OrNull(yt.branch_12_current) IS NULL OR toFloat64OrNull(yt.branch_12_current) < 0
        OR multiIf(
            yt.synthetic_variant = '0', CAST('real' AS Enum8('real' = 0, 'synthetic_v1' = 1, 'synthetic_v2' = 2)),
            yt.synthetic_variant = '1', CAST('synthetic_v1' AS Enum8('real' = 0, 'synthetic_v1' = 1, 'synthetic_v2' = 2)),
            yt.synthetic_variant = '2', CAST('synthetic_v2' AS Enum8('real' = 0, 'synthetic_v1' = 1, 'synthetic_v2' = 2)),
            NULL
        ) IS NULL
        OR yt.entity_id IS NULL OR yt.entity_id = ''
    );


DROP VIEW IF EXISTS staging.safeleak_errors_view;

CREATE VIEW staging.safeleak_errors_view
AS
WITH 
  {inserted_at_start:DateTime64(3, 'Europe/Moscow')} as inserted_start,
  {inserted_at_end:DateTime64(3, 'Europe/Moscow')} as inserted_end,
q0 as (
  select * from staging.safeleak_raw
  where 1=1
    and record_inserted_at > inserted_start
    and record_inserted_at <= inserted_end
)
SELECT
    *,
    multiIf(
        (length(yt._error) > 0), 'kafka_json_parse_error',
        toDateTimeOrNull(yt.timestamp, 'Europe/Moscow') IS NULL, 'invalid_timestamp_format',
        toFloat64OrNull(yt.total_power) < 0, 'negative_total_power',
        toFloat64OrNull(yt.total_residual_current) < 0, 'negative_total_residual_current',
        toFloat64OrNull(yt.branch_1_power) < 0 OR toFloat64OrNull(yt.branch_1_current) < 0, 'negative_branch_1_value',
        toFloat64OrNull(yt.branch_2_power) < 0 OR toFloat64OrNull(yt.branch_2_current) < 0, 'negative_branch_2_value',
        toFloat64OrNull(yt.branch_3_power) < 0 OR toFloat64OrNull(yt.branch_3_current) < 0, 'negative_branch_3_value',
        toFloat64OrNull(yt.branch_4_power) < 0 OR toFloat64OrNull(yt.branch_4_current) < 0, 'negative_branch_4_value',
        toFloat64OrNull(yt.branch_5_power) < 0 OR toFloat64OrNull(yt.branch_5_current) < 0, 'negative_branch_5_value',
        toFloat64OrNull(yt.branch_6_power) < 0 OR toFloat64OrNull(yt.branch_6_current) < 0, 'negative_branch_6_value',
        toFloat64OrNull(yt.branch_7_power) < 0 OR toFloat64OrNull(yt.branch_7_current) < 0, 'negative_branch_7_value',
        toFloat64OrNull(yt.branch_8_power) < 0 OR toFloat64OrNull(yt.branch_8_current) < 0, 'negative_branch_8_value',
        toFloat64OrNull(yt.branch_9_power) < 0 OR toFloat64OrNull(yt.branch_9_current) < 0, 'negative_branch_9_value',
        toFloat64OrNull(yt.branch_10_power) < 0 OR toFloat64OrNull(yt.branch_10_current) < 0, 'negative_branch_10_value',
        toFloat64OrNull(yt.branch_11_power) < 0 OR toFloat64OrNull(yt.branch_11_current) < 0, 'negative_branch_11_value',
        toFloat64OrNull(yt.branch_12_power) < 0 OR toFloat64OrNull(yt.branch_12_current) < 0, 'negative_branch_12_value',
        multiIf(
            yt.synthetic_variant = '0', CAST('real' AS Enum8('real' = 0, 'synthetic_v1' = 1, 'synthetic_v2' = 2)),
            yt.synthetic_variant = '1', CAST('synthetic_v1' AS Enum8('real' = 0, 'synthetic_v1' = 1, 'synthetic_v2' = 2)),
            yt.synthetic_variant = '2', CAST('synthetic_v2' AS Enum8('real' = 0, 'synthetic_v1' = 1, 'synthetic_v2' = 2)),
            NULL
        ) IS NULL, 'invalid_synthetic_variant',
        yt.entity_id IS NULL OR yt.entity_id = '', 'empty_entity_id',
        'unknown_error'
    ) AS error_reason
FROM q0 yt
WHERE
    (length(yt._error) > 0)
    OR toDateTimeOrNull(yt.timestamp, 'Europe/Moscow') IS NULL
    OR toFloat64OrNull(yt.total_power) IS NULL OR toFloat64OrNull(yt.total_power) < 0
    OR toFloat64OrNull(yt.total_residual_current) IS NULL OR toFloat64OrNull(yt.total_residual_current) < 0
    OR toFloat64OrNull(yt.branch_1_power) IS NULL OR toFloat64OrNull(yt.branch_1_power) < 0
    OR toFloat64OrNull(yt.branch_1_current) IS NULL OR toFloat64OrNull(yt.branch_1_current) < 0
    OR toFloat64OrNull(yt.branch_2_power) IS NULL OR toFloat64OrNull(yt.branch_2_power) < 0
    OR toFloat64OrNull(yt.branch_2_current) IS NULL OR toFloat64OrNull(yt.branch_2_current) < 0
    OR toFloat64OrNull(yt.branch_3_power) IS NULL OR toFloat64OrNull(yt.branch_3_power) < 0
    OR toFloat64OrNull(yt.branch_3_current) IS NULL OR toFloat64OrNull(yt.branch_3_current) < 0
    OR toFloat64OrNull(yt.branch_4_power) IS NULL OR toFloat64OrNull(yt.branch_4_power) < 0
    OR toFloat64OrNull(yt.branch_4_current) IS NULL OR toFloat64OrNull(yt.branch_4_current) < 0
    OR toFloat64OrNull(yt.branch_5_power) IS NULL OR toFloat64OrNull(yt.branch_5_power) < 0
    OR toFloat64OrNull(yt.branch_5_current) IS NULL OR toFloat64OrNull(yt.branch_5_current) < 0
    OR toFloat64OrNull(yt.branch_6_power) IS NULL OR toFloat64OrNull(yt.branch_6_power) < 0
    OR toFloat64OrNull(yt.branch_6_current) IS NULL OR toFloat64OrNull(yt.branch_6_current) < 0
    OR toFloat64OrNull(yt.branch_7_power) IS NULL OR toFloat64OrNull(yt.branch_7_power) < 0
    OR toFloat64OrNull(yt.branch_7_current) IS NULL OR toFloat64OrNull(yt.branch_7_current) < 0
    OR toFloat64OrNull(yt.branch_8_power) IS NULL OR toFloat64OrNull(yt.branch_8_power) < 0
    OR toFloat64OrNull(yt.branch_8_current) IS NULL OR toFloat64OrNull(yt.branch_8_current) < 0
    OR toFloat64OrNull(yt.branch_9_power) IS NULL OR toFloat64OrNull(yt.branch_9_power) < 0
    OR toFloat64OrNull(yt.branch_9_current) IS NULL OR toFloat64OrNull(yt.branch_9_current) < 0
    OR toFloat64OrNull(yt.branch_10_power) IS NULL OR toFloat64OrNull(yt.branch_10_power) < 0
    OR toFloat64OrNull(yt.branch_10_current) IS NULL OR toFloat64OrNull(yt.branch_10_current) < 0
    OR toFloat64OrNull(yt.branch_11_power) IS NULL OR toFloat64OrNull(yt.branch_11_power) < 0
    OR toFloat64OrNull(yt.branch_11_current) IS NULL OR toFloat64OrNull(yt.branch_11_current) < 0
    OR toFloat64OrNull(yt.branch_12_power) IS NULL OR toFloat64OrNull(yt.branch_12_power) < 0
    OR toFloat64OrNull(yt.branch_12_current) IS NULL OR toFloat64OrNull(yt.branch_12_current) < 0
    OR multiIf(
        yt.synthetic_variant = '0', CAST('real' AS Enum8('real' = 0, 'synthetic_v1' = 1, 'synthetic_v2' = 2)),
        yt.synthetic_variant = '1', CAST('synthetic_v1' AS Enum8('real' = 0, 'synthetic_v1' = 1, 'synthetic_v2' = 2)),
        yt.synthetic_variant = '2', CAST('synthetic_v2' AS Enum8('real' = 0, 'synthetic_v1' = 1, 'synthetic_v2' = 2)),
        NULL
    ) IS NULL
    OR yt.entity_id IS NULL OR yt.entity_id = '';

--

DROP TABLE IF EXISTS data_marts.safeleak_hourly_mart;

CREATE TABLE data_marts.safeleak_hourly_mart
(
    entity_id LowCardinality(String),
    hour DateTime,
    events_cnt AggregateFunction(count),
    avg_residual AggregateFunction(avg, Float64),
    max_power AggregateFunction(max, Float64),
    p95_branch_1_current AggregateFunction(quantileTDigest(0.95), Float64)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(hour)
ORDER BY (entity_id, hour);

DROP TABLE IF EXISTS data_marts.mv_safeleak_mart;

CREATE MATERIALIZED VIEW data_marts.mv_safeleak_mart TO data_marts.safeleak_hourly_mart
(
    entity_id LowCardinality(String),
    hour DateTime,
    events_cnt AggregateFunction(count),
    avg_residual AggregateFunction(avg, Float64),
    max_power AggregateFunction(max, Float64),
    p95_branch_1_current AggregateFunction(quantileTDigest(0.95), Float64)
)
AS
SELECT
    entity_id,
    toStartOfHour(event_time) AS hour,
    countState() AS events_cnt,
    avgState(total_residual_current) AS avg_residual,
    maxState(total_power) AS max_power,
    quantileTDigestState(0.95)(branch_1_current) AS p95_branch_1_current
FROM storage.safeleak_clean
GROUP BY entity_id, hour;

DROP VIEW IF EXISTS data_marts.v_safeleak_hourly;

CREATE VIEW data_marts.v_safeleak_hourly AS
SELECT
    entity_id,
    hour,
    countMerge(events_cnt) AS events_cnt,
    avgMerge(avg_residual) AS avg_residual,
    maxMerge(max_power) AS max_power,
    quantileTDigestMerge(0.95)(p95_branch_1_current) AS p95_branch_1_current
FROM data_marts.safeleak_hourly_mart
GROUP BY entity_id, hour;