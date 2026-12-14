select * from flow_bench;

-- using VARIANT inspection functions
SELECT
    row_id,
    variant_typeof(log_event) AS event_detailed_type,
    variant_type(log_event) AS event_top_type,
    variant_keys(log_event) AS top_level_keys,
    variant_type(log_event, 'status') AS status_top_type,
    variant_typeof(variant_extract(log_event, 'status')) AS status_detailed_type,
    variant_keys(log_event, 'status') AS status_nested_keys
FROM flow_bench
ORDER BY row_id;

-- distribution of status types

SELECT
    variant_type(log_event, 'status') AS status_type,
    COUNT(*) AS records
FROM flow_bench
GROUP BY 1
ORDER BY records DESC;


-- seeing the shredded action
EXPLAIN ANALYZE
SELECT
    COUNT(*) AS matching_rows,
    MIN(log_event.dst_port::INTEGER) AS min_port,
    MAX(log_event.dst_port::INTEGER) AS max_port
FROM flow_bench
WHERE log_event.dst_port::INTEGER = 8443;

-- compare the difference shredding brings by running identical queries against tables with the same content

-- Disable shredding for comparison
SET variant_minimum_shredding_size = -1;

CREATE OR REPLACE TABLE flow_bench_unshredded AS
SELECT * FROM flow_bench;
CHECKPOINT;

-- Re-enable default shredding threshold (30,000 rows)
SET variant_minimum_shredding_size = 30000;

CREATE OR REPLACE TABLE flow_bench_shredded AS
SELECT * FROM flow_bench;
CHECKPOINT;

-- Enable detailed profiling to compare scan metrics
PRAGMA enable_profiling = 'query_tree';

SELECT COUNT(*) FROM flow_bench_unshredded WHERE log_event.dst_port::INTEGER = 443;
SELECT COUNT(*) FROM flow_bench_shredded   WHERE log_event.dst_port::INTEGER = 443;
