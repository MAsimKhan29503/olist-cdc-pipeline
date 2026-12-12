-- One row per version of a customer
CREATE TABLE cdc.dim_customers_history (
    customer_id              text        NOT NULL,
    customer_unique_id       text,
    customer_zip_code_prefix text,
    customer_city            text,
    customer_state           text,
    valid_from               timestamptz NOT NULL,  -- when this version became true
    valid_to                 timestamptz,           -- when the next version replaced it (NULL = still true)
    is_current               boolean     NOT NULL,
    _source_lsn              bigint      NOT NULL,  -- LSN of the event that started this version
    PRIMARY KEY (customer_id, _source_lsn)
);

CREATE INDEX idx_dim_customers_history_current
    ON cdc.dim_customers_history (customer_id) WHERE is_current;

-- Lets us find one customer's events in the change log quickly
CREATE INDEX idx_change_log_customers
    ON cdc.change_log ((row_key->>'customer_id')) WHERE table_name = 'customers';

-- Turns the change log of the given customers into SCD Type 2 versions
CREATE OR REPLACE FUNCTION cdc.derive_customer_history(p_customer_ids text[])
RETURNS TABLE (
    customer_id              text,
    customer_unique_id       text,
    customer_zip_code_prefix text,
    customer_city            text,
    customer_state           text,
    valid_from               timestamptz,
    valid_to                 timestamptz,
    is_current               boolean,
    _source_lsn              bigint
)
LANGUAGE sql STABLE AS $$
WITH events AS (
    -- One row per (customer, LSN): drops the same change delivered twice
    SELECT DISTINCT ON (l.row_key->>'customer_id', l.source_lsn)
           l.row_key->>'customer_id' AS customer_id,
           l.op, l.after, l.source_lsn, l.source_ts_ms
    FROM cdc.change_log l
    WHERE l.table_name = 'customers'
      AND l.row_key->>'customer_id' = ANY (p_customer_ids)
    ORDER BY l.row_key->>'customer_id', l.source_lsn, l.change_id
),
tagged AS (
    -- A short fingerprint of the tracked attributes (or "deleted")
    SELECT e.*,
           CASE WHEN e.op = 'd' THEN '<deleted>'
                ELSE concat_ws('|', e.after->>'customer_unique_id',
                                    e.after->>'customer_zip_code_prefix',
                                    e.after->>'customer_city',
                                    e.after->>'customer_state')
           END AS state_key
    FROM events e
),
changes AS (
    -- Keep only events that really changed something, in true (LSN) order
    SELECT x.*
    FROM (
        SELECT t.*, LAG(t.state_key) OVER (PARTITION BY t.customer_id ORDER BY t.source_lsn) AS prev_state
        FROM tagged t
    ) x
    WHERE x.prev_state IS DISTINCT FROM x.state_key
),
spans AS (
    -- A version lasts until the next real change starts
    SELECT c.*,
           LEAD(c.source_ts_ms) OVER (PARTITION BY c.customer_id ORDER BY c.source_lsn) AS next_ts_ms
    FROM changes c
)
SELECT s.customer_id,
       s.after->>'customer_unique_id',
       s.after->>'customer_zip_code_prefix',
       s.after->>'customer_city',
       s.after->>'customer_state',
       to_timestamp(s.source_ts_ms / 1000.0),
       to_timestamp(s.next_ts_ms / 1000.0),
       s.next_ts_ms IS NULL,
       s.source_lsn
FROM spans s
WHERE s.op <> 'd';
$$;