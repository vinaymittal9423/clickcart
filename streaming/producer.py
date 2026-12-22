"""Sends click events to Kafka at a steady rate, with a few unreadable messages mixed in."""
import argparse
import json
import os
import random
import time
from datetime import datetime, timezone

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from pipeline import generate, markers

BROKER = os.environ.get("KAFKA_BROKER", "localhost:9092")


def ensure_topics():
    admin = AdminClient({"bootstrap.servers": BROKER})
    topics = [NewTopic("clicks", num_partitions=3, replication_factor=1),
              NewTopic("clicks.unreadable", num_partitions=1, replication_factor=1)]
    for name, future in admin.create_topics(topics).items():
        try:
            future.result()
            print(f"created topic {name}")
        except Exception as error:
            if "already exists" not in str(error).lower():
                raise


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--events", type=int, default=6000)
    p.add_argument("--per-second", type=int, default=200)
    p.add_argument("--unreadable-rate", type=float, default=0.005)
    a = p.parse_args()

    ensure_topics()
    # Idempotent: a network retry cannot write the same message twice.
    producer = Producer({"bootstrap.servers": BROKER, "enable.idempotence": True, "compression.type": "lz4"})
    delivered, failed = {}, []

    def on_delivery(error, message):
        if error:
            failed.append(str(error))
        else:
            delivered[message.partition()] = delivered.get(message.partition(), 0) + 1

    rng = random.Random(3)
    seed = str(time.time_ns())  # new event ids every time, or the stream would drop them as duplicates
    rows = generate.clicks(a.events, datetime.now(timezone.utc).date().isoformat(), seed=seed)[:a.events]
    started = time.time()
    for i, row in enumerate(rows):
        row["event_id"] = f"{seed}-{i}"
        row["event_at"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        body = "{not json" if rng.random() < a.unreadable_rate else json.dumps(row)
        # Keyed by session, so one visitor's events stay in order on one partition.
        producer.produce("clicks", key=row["session_id"], value=body, on_delivery=on_delivery)
        producer.poll(0)
        if (i + 1) % a.per_second == 0:
            print(f"sent {i + 1} events")
            time.sleep(max(0, (i + 1) / a.per_second - (time.time() - started)))
    producer.flush(30)
    if failed:
        raise SystemExit(f"{len(failed)} messages were not delivered, first error: {failed[0]}")
    total = sum(delivered.values())
    print(f"delivered {total} events in {time.time() - started:.1f} s")
    markers.metric("events delivered", total)
    markers.table("Messages per partition", ["partition", "messages"], sorted(delivered.items()))
    columns = ["session_id", "product_id", "event_type", "event_at"]
    markers.table("Events as sent", columns, [[r[c] for c in columns] for r in rows[:5]])


if __name__ == "__main__":
    main()
