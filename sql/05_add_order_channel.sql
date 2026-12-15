-- Schema evolution: the source added orders.order_channel (nullable text).

ALTER TABLE cdc.orders ADD COLUMN IF NOT EXISTS order_channel text;

-- Backfill: for every order whose events carry the new field, use its latest known value.
-- Orders not touched since the source change stay NULL, which matches the source.
UPDATE cdc.orders o
SET order_channel = x.channel
FROM (
    SELECT DISTINCT ON (row_key->>'order_id')
           row_key->>'order_id' AS order_id,
           after->>'order_channel' AS channel
    FROM cdc.change_log
    WHERE table_name = 'orders'
      AND op IN ('r', 'c', 'u')
      AND after ? 'order_channel'
    ORDER BY row_key->>'order_id', source_lsn DESC
) x
WHERE o.order_id = x.order_id;