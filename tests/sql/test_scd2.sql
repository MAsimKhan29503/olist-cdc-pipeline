-- SCD2 tests. Runs inside a transaction that is rolled back, so it is safe on any database.
\set ON_ERROR_STOP on
BEGIN;

-- Customer t1: sao paulo -> rio -> curitiba, then a no-op update (curitiba again)
INSERT INTO cdc.change_log
    (kafka_topic, kafka_partition, kafka_offset, table_name, op, row_key, before, after,
     source_lsn, source_ts_ms, event_ts_ms)
VALUES
 ('t', 0, 1, 'customers', 'c', '{"customer_id":"t1"}', NULL,
  '{"customer_id":"t1","customer_unique_id":"u1","customer_zip_code_prefix":"01310","customer_city":"sao paulo","customer_state":"SP"}',
  100, 1000000, 1000000),
 ('t', 0, 2, 'customers', 'u', '{"customer_id":"t1"}', NULL,
  '{"customer_id":"t1","customer_unique_id":"u1","customer_zip_code_prefix":"20040","customer_city":"rio de janeiro","customer_state":"RJ"}',
  200, 2000000, 2000000),
 ('t', 0, 3, 'customers', 'u', '{"customer_id":"t1"}', NULL,
  '{"customer_id":"t1","customer_unique_id":"u1","customer_zip_code_prefix":"80010","customer_city":"curitiba","customer_state":"PR"}',
  300, 3000000, 3000000),
 ('t', 0, 4, 'customers', 'u', '{"customer_id":"t1"}', NULL,
  '{"customer_id":"t1","customer_unique_id":"u1","customer_zip_code_prefix":"80010","customer_city":"curitiba","customer_state":"PR"}',
  400, 4000000, 4000000);

-- 1. Basic history: the no-op update must not create a version
DO $$
BEGIN
  IF (SELECT count(*) FROM cdc.derive_customer_history(ARRAY['t1'])) <> 3 THEN
    RAISE EXCEPTION 'basic: expected 3 versions (no-op update ignored)';
  END IF;
  IF (SELECT string_agg(customer_city, ',' ORDER BY valid_from)
      FROM cdc.derive_customer_history(ARRAY['t1'])) <> 'sao paulo,rio de janeiro,curitiba' THEN
    RAISE EXCEPTION 'basic: wrong versions or order';
  END IF;
  IF (SELECT count(*) FROM cdc.derive_customer_history(ARRAY['t1']) WHERE is_current) <> 1 THEN
    RAISE EXCEPTION 'basic: expected exactly one current version';
  END IF;
  IF EXISTS (SELECT 1 FROM (
        SELECT valid_to, lead(valid_from) OVER (ORDER BY valid_from) AS next_from
        FROM cdc.derive_customer_history(ARRAY['t1'])) x
      WHERE valid_to IS NOT NULL AND valid_to <> next_from) THEN
    RAISE EXCEPTION 'basic: gap or overlap between versions';
  END IF;
END $$;

-- 2. Duplicate delivery: every event again under new Kafka offsets
INSERT INTO cdc.change_log
    (kafka_topic, kafka_partition, kafka_offset, table_name, op, row_key, before, after,
     source_lsn, source_ts_ms, event_ts_ms)
SELECT kafka_topic, kafka_partition, kafka_offset + 1000, table_name, op, row_key, before, after,
       source_lsn, source_ts_ms, event_ts_ms
FROM cdc.change_log WHERE row_key->>'customer_id' = 't1';

DO $$
BEGIN
  IF (SELECT count(*) FROM cdc.derive_customer_history(ARRAY['t1'])) <> 3 THEN
    RAISE EXCEPTION 'duplicates: history changed after duplicate delivery';
  END IF;
END $$;

-- 3. Late event: arrives last but happened between rio and curitiba
INSERT INTO cdc.change_log
    (kafka_topic, kafka_partition, kafka_offset, table_name, op, row_key, before, after,
     source_lsn, source_ts_ms, event_ts_ms)
VALUES
 ('t', 0, 5000, 'customers', 'u', '{"customer_id":"t1"}', NULL,
  '{"customer_id":"t1","customer_unique_id":"u1","customer_zip_code_prefix":"60010","customer_city":"fortaleza","customer_state":"CE"}',
  250, 2500000, 2500000);

DO $$
BEGIN
  IF (SELECT string_agg(customer_city, ',' ORDER BY valid_from)
      FROM cdc.derive_customer_history(ARRAY['t1'])) <> 'sao paulo,rio de janeiro,fortaleza,curitiba' THEN
    RAISE EXCEPTION 'late event: did not slot in by LSN';
  END IF;
END $$;

-- 4. Delete closes the last version and leaves no current one
INSERT INTO cdc.change_log
    (kafka_topic, kafka_partition, kafka_offset, table_name, op, row_key, before, after,
     source_lsn, source_ts_ms, event_ts_ms)
VALUES
 ('t', 0, 6000, 'customers', 'd', '{"customer_id":"t1"}',
  '{"customer_id":"t1","customer_unique_id":"u1","customer_zip_code_prefix":"80010","customer_city":"curitiba","customer_state":"PR"}',
  NULL, 500, 5000000, 5000000);

DO $$
BEGIN
  IF (SELECT count(*) FROM cdc.derive_customer_history(ARRAY['t1']) WHERE is_current) <> 0 THEN
    RAISE EXCEPTION 'delete: no version should be current after a delete';
  END IF;
  IF (SELECT valid_to FROM cdc.derive_customer_history(ARRAY['t1']) WHERE customer_city = 'curitiba')
     <> to_timestamp(5000) THEN
    RAISE EXCEPTION 'delete: the last version should end at the delete time';
  END IF;
END $$;

SELECT 'SCD2 tests passed' AS result;
ROLLBACK;