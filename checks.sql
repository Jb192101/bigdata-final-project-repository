-- Группировка сообщений по ошибкам

SELECT error_reason, count() 
FROM staging.safeleak_errors 
GROUP BY error_reason;

-- Сравнение характеристик запросов с skip индексами, проекцией и без них

SELECT 
    toStartOfHour(toDateTimeOrNull(timestamp, 'Europe/Moscow')) AS hour,
    count() AS total_events,
    avg(toFloat64OrNull(total_residual_current)) AS avg_residual,
    queryID() AS query_id
FROM staging.safeleak_raw
WHERE toDateTimeOrNull(timestamp, 'Europe/Moscow') IS NOT NULL
GROUP BY hour
ORDER BY hour
SETTINGS use_query_cache = 0;

SELECT 
    toStartOfHour(event_time) AS hour,
    count() AS total_events,
    avg(total_residual_current) AS avg_residual,
    queryID() AS query_id
FROM storage.safeleak_clean
GROUP BY hour
ORDER BY hour
SETTINGS use_query_cache = 0, optimize_use_projections = 0;

ALTER TABLE storage.safeleak_clean MATERIALIZE INDEX idx_branch_1_current;
ALTER TABLE storage.safeleak_clean MATERIALIZE INDEX idx_total_residual;
ALTER TABLE storage.safeleak_clean MATERIALIZE PROJECTION proj_entity_hourly;

SELECT 
    toStartOfHour(event_time) AS hour,
    count() AS total_events,
    avg(total_residual_current) AS avg_residual,
    queryID() AS query_id
FROM storage.safeleak_clean
GROUP BY hour
ORDER BY hour
SETTINGS use_query_cache = 0;

SELECT 
    hour,
    countMerge(events_cnt) AS total_events,
    avgMerge(avg_residual) AS avg_residual,
    queryID() AS query_id
FROM data_marts.safeleak_hourly_mart
GROUP BY hour
ORDER BY hour
SETTINGS use_query_cache = 0;

SELECT 
    query_id,
    query_duration_ms,
    read_rows,
    formatReadableSize(read_bytes) AS read_bytes
FROM system.query_log 
WHERE type = 'QueryFinish' 
  AND query_id IN (
    '<query_id_raw>',
    '<query_id_clean_without_projection>',
    '<query_id_clean_with_projection>',
    '<query_id_data_marts>'
  );


-- Вывод информации об использовании индексов

EXPLAIN indexes = 1
SELECT count() 
FROM storage.safeleak_clean 
WHERE branch_1_current = 0.5
SETTINGS use_query_cache = 0, optimize_use_projections = 0, use_skip_indexes = 1, force_data_skipping_indices = 'idx_branch_1_current';

EXPLAIN indexes = 1
SELECT 
    entity_id, 
    toStartOfHour(event_time) AS hour, 
    avg(total_residual_current) 
FROM storage.safeleak_clean 
GROUP BY entity_id, hour
SETTINGS use_query_cache = 0, force_optimize_projection = 1;