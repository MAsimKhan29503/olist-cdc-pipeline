"""Step 11: a print-only consumer. Reads CDC events from Kafka and prints one line each."""
import argparse
import json
import os

from confluent_kafka import Consumer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
TOPICS = ["olist.public.customers", "olist.public.orders", "olist.public.order_items"]


def describe(msg):
    """Turn one Kafka message into a readable line."""
    key = json.loads(msg.key()) if msg.key() else None
    if msg.value() is None:  # a tombstone: same key, empty value
        return f"TOMBSTONE  {msg.topic()}  key={key}"
    event = json.loads(msg.value())
    source = event["source"]
    return (
        f"op={event['op']}  table={source['table']:<12}  key={key}  "
        f"lsn={source['lsn']}  partition={msg.partition()}  offset={msg.offset()}"
    )


def on_assign(consumer, partitions):
    print(f"Ready. Assigned {len(partitions)} partitions. Waiting for messages...")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--max", type=int, default=20, help="stop after N messages")
    parser.add_argument("--live", action="store_true",
                        help="only show new messages (default: start from the oldest)")
    args = parser.parse_args()

    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": "cdc-print-live" if args.live else "cdc-print-earliest",
        "auto.offset.reset": "latest" if args.live else "earliest",
        "enable.auto.commit": False,  # we never save a bookmark in this step
    })
    consumer.subscribe(TOPICS, on_assign=on_assign)

    shown = 0
    try:
        while shown < args.max:
            msg = consumer.poll(1.0)  # wait up to 1 second for a message
            if msg is None:
                continue
            if msg.error():
                print("ERROR:", msg.error())
                continue
            print(describe(msg))
            shown += 1
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()
        print(f"Stopped after {shown} messages.")


if __name__ == "__main__":
    main()