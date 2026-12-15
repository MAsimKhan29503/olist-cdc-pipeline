-- Robustness test for the SCD2 derivation.
-- Everything runs inside a transaction that is rolled back at the end.
BEGIN;

\echo
\echo '=== 1. BEFORE: versions of scd-test-001 ==='
SELECT customer_city, valid_from, valid_to, is_current
FROM cdc.derive_customer_history(ARRAY['scd-test-001']) ORDER BY valid_from;

-- DUPLICATES: deliver every event of this customer a second time (new Kafka offsets)
INSERT INTO cdc.change_log
    (kafka_topic, kafka_partition, kafka_offset, table_name, op, row_key, before, after,
     source_lsn, source_ts_ms, event_ts_ms)
SELECT kafka_topic, kafka_partition, kafka_offset + 900000000, table_name, op, row_key,
       before, after, source_lsn, source_ts_ms, event_ts_ms
FROM cdc.change_log
WHERE table_name = 'customers' AND row_key->>'customer_id' = 'scd-test-001';

\echo
\echo '=== 2. AFTER DUPLICATES: must be identical to section 1 ==='
SELECT customer_city, valid_from, valid_to, is_current
FROM cdc.derive_customer_history(ARRAY['scd-test-001']) ORDER BY valid_from;

-- LATE EVENT: arrives last (highest change_id) but happened between curitiba and salvador
WITH curitiba AS (
    SELECT * FROM cdc.change_log
    WHERE table_name = 'customers' AND row_key->>'customer_id' = 'scd-test-001'
      AND after->>'customer_city' = 'curitiba' ORDER BY source_lsn LIMIT 1
), salvador AS (
    SELECT * FROM cdc.change_log
    WHERE table_name = 'customers' AND row_key->>'customer_id' = 'scd-test-001'
      AND after->>'customer_city' = 'salvador' ORDER BY source_lsn LIMIT 1
)
INSERT INTO cdc.change_log
    (kafka_topic, kafka_partition, kafka_offset, table_name, op, row_key, before, after,
     source_lsn, source_ts_ms, event_ts_ms)
SELECT c.kafka_topic, c.kafka_partition, 800000000, c.table_name, 'u', c.row_key, c.after,
       jsonb_set(c.after, '{customer_city}', '"fortaleza"'),
       (c.source_lsn + s.source_lsn) / 2,
       (c.source_ts_ms + s.source_ts_ms) / 2,
       c.event_ts_ms
FROM curitiba c, salvador s;

\echo
\echo '=== 3. AFTER LATE EVENT: fortaleza must slot in between curitiba and salvador ==='
SELECT customer_city, valid_from, valid_to, is_current
FROM cdc.derive_customer_history(ARRAY['scd-test-001']) ORDER BY valid_from;

ROLLBACK;