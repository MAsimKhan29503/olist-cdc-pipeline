"""Step 13: read CDC events from Kafka; keep a full change log AND a current-state copy.

For each batch, in ONE database transaction:
  1. append every event to cdc.change_log (duplicates are skipped)
  2. apply the events to the current-state tables (upserts and deletes, guarded by LSN)
Only after that transaction commits do we commit the offset to Kafka.
"""
import json
import os
from collections import namedtuple
from datetime import datetime, timedelta
from decimal import Decimal
import argparse
import psycopg2
from confluent_kafka import Consumer
from psycopg2.extras import execute_values

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
TOPICS = ["olist.public.customers", "olist.public.orders", "olist.public.order_items"]
GROUP_ID = "cdc-warehouse-consumer"
BATCH_SIZE = 500
POLL_TIMEOUT = float(os.getenv("POLL_TIMEOUT", "1.0"))  # seconds to wait for a batch
EPOCH = datetime(1970, 1, 1)

WAREHOUSE = dict(
    host=os.getenv("WAREHOUSE_DB_HOST", "localhost"),
    port=int(os.getenv("WAREHOUSE_DB_PORT", "5436")),
    user=os.getenv("WAREHOUSE_DB_USER", "postgres"),
    password=os.getenv("WAREHOUSE_DB_PASSWORD", "postgres"),
    dbname=os.getenv("WAREHOUSE_DB_NAME", "olist_warehouse"),
)

# How each current-state table maps to a Debezium event
TABLES = {
    "customers": {
        "pk": ["customer_id"],
        "cols": ["customer_id", "customer_unique_id", "customer_zip_code_prefix",
                 "customer_city", "customer_state"],
        "timestamps": [],
        "decimals": [],
    },
    "orders": {
        "pk": ["order_id"],
        "cols": ["order_id", "customer_id", "order_status", "order_purchase_timestamp",
                 "order_approved_at", "order_delivered_carrier_date",
                 "order_delivered_customer_date", "order_estimated_delivery_date", "order_channel"],
        "timestamps": ["order_purchase_timestamp", "order_approved_at",
                       "order_delivered_carrier_date", "order_delivered_customer_date",
                       "order_estimated_delivery_date"],
        "decimals": [],
    },
    "order_items": {
        "pk": ["order_id", "order_item_id"],
        "cols": ["order_id", "order_item_id", "product_id", "seller_id",
                 "shipping_limit_date", "price", "freight_value"],
        "timestamps": ["shipping_limit_date"],
        "decimals": ["price", "freight_value"],
    },
}

# ---------- SQL (built once from the table descriptions above) ----------
LOG_INSERT_SQL = """
INSERT INTO cdc.change_log
    (kafka_topic, kafka_partition, kafka_offset, table_name, op,
     row_key, before, after, source_lsn, source_ts_ms, event_ts_ms)
VALUES %s
ON CONFLICT (kafka_topic, kafka_partition, kafka_offset) DO NOTHING
"""
LOG_TEMPLATE = "(%s, %s, %s, %s, %s, %s::jsonb, %s::jsonb, %s::jsonb, %s, %s, %s)"


def build_upsert_sql(table, cfg):
    cols = cfg["cols"] + ["_source_lsn", "_source_ts_ms"]
    updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in cols if c not in cfg["pk"])
    sql = (
        f"INSERT INTO cdc.{table} AS t ({', '.join(cols)}, _updated_at) VALUES %s "
        f"ON CONFLICT ({', '.join(cfg['pk'])}) DO UPDATE SET {updates}, _updated_at = now() "
        f"WHERE t._source_lsn <= EXCLUDED._source_lsn"  # never let an older event win
    )
    template = "(" + ", ".join(["%s"] * len(cols)) + ", now())"
    return sql, template


def build_delete_sql(table, cfg):
    pk = cfg["pk"]
    match = " AND ".join(f"t.{c} = d.{c}" for c in pk)
    return (
        f"DELETE FROM cdc.{table} t USING (VALUES %s) AS d({', '.join(pk)}, lsn) "
        f"WHERE {match} AND t._source_lsn <= d.lsn::bigint"
    )


UPSERT = {t: build_upsert_sql(t, cfg) for t, cfg in TABLES.items()}
DELETE = {t: build_delete_sql(t, cfg) for t, cfg in TABLES.items()}

# ---------- Reading events ----------
Event = namedtuple("Event", "topic partition offset key table op before after lsn ts_ms event_ts_ms")


def parse(msg):
    """Kafka message -> Event. Tombstones (empty value) give None."""
    if msg.value() is None:
        return None
    event = json.loads(msg.value())
    source = event["source"]
    return Event(
        topic=msg.topic(), partition=msg.partition(), offset=msg.offset(),
        key=msg.key().decode("utf-8") if msg.key() else None,
        table=source["table"], op=event["op"],
        before=event.get("before"), after=event.get("after"),
        lsn=source.get("lsn"), ts_ms=source.get("ts_ms"), event_ts_ms=event.get("ts_ms"),
    )


def to_json(value):
    return None if value is None else json.dumps(value)


def to_log_row(ev):
    return (ev.topic, ev.partition, ev.offset, ev.table, ev.op, ev.key,
            to_json(ev.before), to_json(ev.after), ev.lsn, ev.ts_ms, ev.event_ts_ms)


def convert(cfg, row):
    """Debezium JSON values -> proper Python values for our columns."""
    values = []
    for col in cfg["cols"]:
        v = row.get(col)
        if v is None:
            values.append(None)
        elif col in cfg["timestamps"]:
            values.append(EPOCH + timedelta(microseconds=v))  # microseconds since 1970
        elif col in cfg["decimals"]:
            values.append(Decimal(v))                           # prices arrive as strings
        else:
            values.append(v)
    return tuple(values)


# ---------- Applying events to the current-state tables ----------
def apply_current_state(cur, events):
    # Keep only the LAST event per row: it decides the row's final state in this batch.
    latest = {}
    for ev in events:
        cfg = TABLES.get(ev.table)
        if cfg is None:
            continue
        row = ev.before if ev.op == "d" else ev.after
        latest[(ev.table, tuple(row[c] for c in cfg["pk"]))] = ev

    upserts = {t: [] for t in TABLES}
    deletes = {t: [] for t in TABLES}
    for (table, key), ev in latest.items():
        if ev.op == "d":
            deletes[table].append(key + (ev.lsn,))
        else:
            upserts[table].append(convert(TABLES[table], ev.after) + (ev.lsn, ev.ts_ms))

    upserted = deleted = 0
    for table, rows in upserts.items():
        if rows:
            sql, template = UPSERT[table]
            execute_values(cur, sql, rows, template=template, page_size=len(rows))
            upserted += cur.rowcount
    for table, rows in deletes.items():
        if rows:
            execute_values(cur, DELETE[table], rows, page_size=len(rows))
            deleted += cur.rowcount
    return upserted, deleted


HISTORY_COLS = ("customer_id, customer_unique_id, customer_zip_code_prefix, customer_city, "
                "customer_state, valid_from, valid_to, is_current, _source_lsn")


def refresh_customer_history(cur, events):
    """Rebuild the SCD2 versions of every customer touched by this batch, from the change log."""
    ids = set()
    for ev in events:
        if ev.table != "customers":
            continue
        row = ev.before if ev.op == "d" else ev.after
        ids.add(row["customer_id"])
    if not ids:
        return 0
    ids = sorted(ids)
    cur.execute("DELETE FROM cdc.dim_customers_history WHERE customer_id = ANY(%s)", (ids,))
    cur.execute(
        f"INSERT INTO cdc.dim_customers_history ({HISTORY_COLS}) "
        f"SELECT {HISTORY_COLS} FROM cdc.derive_customer_history(%s::text[])", (ids,))
    return len(ids)

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--crash-after", type=int, default=0,
                        help="TEST ONLY: hard-crash after N batches, between the DB commit and the Kafka commit")
    args = parser.parse_args()
    batches = 0
    conn = psycopg2.connect(**WAREHOUSE)
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,  # we commit ourselves, after the database commit
    })
    consumer.subscribe(TOPICS)

    print("Consumer started. Press Ctrl+C to stop.")
    try:
        while True:
            messages = consumer.consume(num_messages=BATCH_SIZE, timeout=POLL_TIMEOUT)
            if not messages:
                continue

            events = []
            for msg in messages:
                if msg.error():
                    print("ERROR:", msg.error())
                    continue
                ev = parse(msg)
                if ev is not None:
                    events.append(ev)

            new_log = upserted = deleted = refreshed = 0
            if events:
                with conn.cursor() as cur:
                    execute_values(cur, LOG_INSERT_SQL, [to_log_row(e) for e in events],
                                   template=LOG_TEMPLATE, page_size=len(events))
                    new_log = cur.rowcount
                    upserted, deleted = apply_current_state(cur, events)
                    refreshed = refresh_customer_history(cur, events)
            conn.commit()                           # 1) log + current state saved together
            batches += 1
            if args.crash_after and batches >= args.crash_after:
                print("SIMULATED CRASH: database committed, Kafka offset NOT committed")
                os._exit(1)                         # dies instantly, like a power cut
            consumer.commit(asynchronous=False)     # 2) now move Kafka's bookmark

            print(f"{datetime.now():%H:%M:%S}  read {len(messages):>3}  log +{new_log:>3}  "
              f"state: {upserted:>3} upserted, {deleted:>2} deleted  "
              f"history: {refreshed:>3} customers refreshed")
    except KeyboardInterrupt:
        print("\nStopping...")
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    main()