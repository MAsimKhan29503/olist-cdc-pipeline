"""Step 12: read CDC events from Kafka and store every one in cdc.change_log.

For each batch: (1) write rows to the warehouse and commit, (2) only then commit the
offset to Kafka. A crash between the two means the batch is re-read, and the unique
key on (topic, partition, offset) makes the replay harmless.
"""
import json
import os
from datetime import datetime

import psycopg2
from confluent_kafka import Consumer
from psycopg2.extras import execute_values

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
TOPICS = ["olist.public.customers", "olist.public.orders", "olist.public.order_items"]
GROUP_ID = "cdc-warehouse-consumer"
BATCH_SIZE = 500

WAREHOUSE = dict(
    host=os.getenv("WAREHOUSE_DB_HOST", "localhost"),
    port=int(os.getenv("WAREHOUSE_DB_PORT", "5436")),
    user=os.getenv("WAREHOUSE_DB_USER", "postgres"),
    password=os.getenv("WAREHOUSE_DB_PASSWORD", "postgres"),
    dbname=os.getenv("WAREHOUSE_DB_NAME", "olist_warehouse"),
)

INSERT_SQL = """
INSERT INTO cdc.change_log
    (kafka_topic, kafka_partition, kafka_offset, table_name, op,
     row_key, before, after, source_lsn, source_ts_ms, event_ts_ms)
VALUES %s
ON CONFLICT (kafka_topic, kafka_partition, kafka_offset) DO NOTHING
"""
ROW_TEMPLATE = "(%s, %s, %s, %s, %s, %s::jsonb, %s::jsonb, %s::jsonb, %s, %s, %s)"


def to_json(value):
    """Python dict -> JSON text, keeping a missing value as SQL NULL."""
    return None if value is None else json.dumps(value)


def to_log_row(msg):
    """Turn one Kafka message into a change_log row. Tombstones give None."""
    if msg.value() is None:
        return None
    event = json.loads(msg.value())
    source = event["source"]
    return (
        msg.topic(),
        msg.partition(),
        msg.offset(),
        source["table"],
        event["op"],
        msg.key().decode("utf-8") if msg.key() else None,
        to_json(event.get("before")),
        to_json(event.get("after")),
        source.get("lsn"),
        source.get("ts_ms"),
        event.get("ts_ms"),
    )


def main():
    conn = psycopg2.connect(**WAREHOUSE)
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,  # we commit ourselves, after the database write
    })
    consumer.subscribe(TOPICS)

    total_new = 0
    print("Consumer started. Press Ctrl+C to stop.")
    try:
        while True:
            messages = consumer.consume(num_messages=BATCH_SIZE, timeout=1.0)
            if not messages:
                continue

            rows = []
            for msg in messages:
                if msg.error():
                    print("ERROR:", msg.error())
                    continue
                row = to_log_row(msg)
                if row is not None:
                    rows.append(row)

            new_rows = 0
            if rows:
                with conn.cursor() as cur:
                    execute_values(cur, INSERT_SQL, rows,
                                   template=ROW_TEMPLATE, page_size=len(rows))
                    new_rows = cur.rowcount  # rows really inserted (duplicates skipped)
            conn.commit()                           # 1) rows are safe in the warehouse
            consumer.commit(asynchronous=False)     # 2) now move Kafka's bookmark

            total_new += new_rows
            print(f"{datetime.now():%H:%M:%S}  read {len(messages):>3}  "
                  f"new rows {new_rows:>3}  total new {total_new}")
    except KeyboardInterrupt:
        print("\nStopping...")
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    main()