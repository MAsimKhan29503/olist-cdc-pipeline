CREATE SCHEMA IF NOT EXISTS cdc;

-- ===== Current state: the latest version of each row =====
CREATE TABLE cdc.customers (
    customer_id              text PRIMARY KEY,
    customer_unique_id       text,
    customer_zip_code_prefix text,
    customer_city            text,
    customer_state           text,
    _source_lsn              bigint,
    _source_ts_ms            bigint,
    _updated_at              timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE cdc.orders (
    order_id                      text PRIMARY KEY,
    customer_id                   text,
    order_status                  text,
    order_purchase_timestamp      timestamp,
    order_approved_at             timestamp,
    order_delivered_carrier_date  timestamp,
    order_delivered_customer_date timestamp,
    order_estimated_delivery_date timestamp,
    _source_lsn                   bigint,
    _source_ts_ms                 bigint,
    _updated_at                   timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE cdc.order_items (
    order_id            text NOT NULL,
    order_item_id       integer NOT NULL,
    product_id          text,
    seller_id           text,
    shipping_limit_date timestamp,
    price               numeric(10,2),
    freight_value       numeric(10,2),
    _source_lsn         bigint,
    _source_ts_ms       bigint,
    _updated_at         timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (order_id, order_item_id)
);

-- ===== Change log: every event, append-only (audit trail / replay) =====
CREATE TABLE cdc.change_log (
    change_id       bigserial PRIMARY KEY,
    kafka_topic     text    NOT NULL,
    kafka_partition integer NOT NULL,
    kafka_offset    bigint  NOT NULL,
    table_name      text    NOT NULL,
    op              char(1) NOT NULL,   -- c, u, d, r
    row_key         jsonb,
    before          jsonb,
    after           jsonb,
    source_lsn      bigint,
    source_ts_ms    bigint,             -- when the change was committed in the source
    event_ts_ms     bigint,             -- when Debezium processed it
    ingested_at     timestamptz NOT NULL DEFAULT now(),
    UNIQUE (kafka_topic, kafka_partition, kafka_offset)
);