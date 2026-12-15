"""Prints the health of the CDC pipeline every few seconds:
the Debezium connector's status and the consumer group's lag per topic."""
import json
import os
import time
import urllib.request
from datetime import datetime

from confluent_kafka import Consumer, TopicPartition

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
CONNECT_URL = os.getenv(
    "CONNECT_STATUS_URL", "http://localhost:8083/connectors/olist-source-connector/status")
GROUP_ID = "cdc-warehouse-consumer"
TOPICS = ["olist.public.customers", "olist.public.orders", "olist.public.order_items"]
LAG_ALERT = 100  # more unread messages than this means "BEHIND"
INTERVAL = 2     # seconds between checks


def connector_state():
    """Ask Kafka Connect whether the Debezium connector and its task are running."""
    try:
        with urllib.request.urlopen(CONNECT_URL, timeout=3) as response:
            status = json.load(response)
        states = [status["connector"]["state"]] + [t["state"] for t in status["tasks"]]
        return "RUNNING" if all(s == "RUNNING" for s in states) else "/".join(states)
    except Exception:
        return "UNREACHABLE"


def find_partitions(consumer):
    parts = []
    for topic in TOPICS:
        metadata = consumer.list_topics(topic, timeout=10).topics[topic]
        parts += [TopicPartition(topic, p) for p in metadata.partitions]
    return parts


def main():
    # This consumer never joins the group or reads messages; it only asks Kafka questions.
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GROUP_ID,
        "enable.auto.commit": False,
    })
    partitions = find_partitions(consumer)
    print("Lag monitor started. Press Ctrl+C to stop.")
    try:
        while True:
            lag = {t: 0 for t in TOPICS}
            for tp in consumer.committed(partitions, timeout=10):
                low, high = consumer.get_watermark_offsets(
                    TopicPartition(tp.topic, tp.partition), timeout=10)
                position = tp.offset if tp.offset >= 0 else low  # no bookmark yet = start of topic
                lag[tp.topic] += max(high - position, 0)

            total = sum(lag.values())
            connector = connector_state()
            healthy = connector == "RUNNING" and total <= LAG_ALERT
            per_topic = "  ".join(f"{t.split('.')[-1]}={n}" for t, n in lag.items())
            print(f"{datetime.now():%H:%M:%S}  connector={connector:<11}  lag: {per_topic}  "
                  f"total={total:<5} {'OK' if healthy else 'ATTENTION'}")
            time.sleep(INTERVAL)
    except KeyboardInterrupt:
        print("\nStopped.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()