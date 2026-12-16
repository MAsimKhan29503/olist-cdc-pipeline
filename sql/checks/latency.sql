-- End-to-end latency: source commit -> row landed in the warehouse.
-- Usage: psql -v since=<change_id before the test run> < latency.sql
SELECT count(*) AS events,
       round(percentile_cont(0.50) WITHIN GROUP (ORDER BY lat)::numeric, 3) AS p50_seconds,
       round(percentile_cont(0.95) WITHIN GROUP (ORDER BY lat)::numeric, 3) AS p95_seconds,
       round(percentile_cont(0.99) WITHIN GROUP (ORDER BY lat)::numeric, 3) AS p99_seconds,
       round(max(lat)::numeric, 3)                                         AS max_seconds
FROM (
    SELECT extract(epoch FROM ingested_at - to_timestamp(source_ts_ms / 1000.0))::double precision AS lat
    FROM cdc.change_log
    WHERE change_id > :since AND change_id <= :until
      AND op IN ('c', 'u', 'd')   -- real changes only, not snapshot rows
) t;