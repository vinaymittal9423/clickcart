"""Sends hashtags from live public Bluesky posts to Kafka.

Only the hashtag, language and minute are kept. The author, text and post address are dropped here,
before anything reaches Kafka.
"""
import argparse
import json
import os
import time
from collections import Counter
from datetime import datetime, timezone

from pipeline import markers

BROKER = os.environ.get("KAFKA_BROKER", "localhost:9092")
TOPIC = "hashtags"
FEED = "wss://jetstream2.us-east.bsky.network/subscribe?wantedCollections=app.bsky.feed.post"

# A simple filter for adult content. It will not catch everything.
BLOCKED_ANYWHERE = ("nsfw", "porn", "nude", "hentai", "onlyfans", "fansly", "fetish", "xxx", "boobs", "hotwife", "bdsm",
                    "pussy", "labia", "biglips", "meatyflaps", "erotic", "camgirl", "blowjob", "lewd")
BLOCKED_EXACT = {"sex", "sexy", "kink", "kinky", "milf", "adult", "ass", "naked", "horny", "yiff", "18plus",
                 "cock", "dick", "tits", "cum", "anal", "feet", "fcf"}


def blocked(tag):
    return tag in BLOCKED_EXACT or any(word in tag for word in BLOCKED_ANYWHERE)


def readable(tag):
    return tag.isascii() and any(c.isalpha() for c in tag) and len(tag) <= 50


def hashtags(event):
    """Turns one feed event into the messages to send. Most posts give an empty list."""
    commit = event.get("commit") or {}
    if commit.get("operation") != "create":
        return []
    post = commit.get("record") or {}
    language = next((x for x in post.get("langs") or [] if x.lower().split("-")[0] == "en"), None)
    marked_sensitive = (post.get("labels") or {}).get("values")
    if not language or marked_sensitive:
        return []
    tags = list(post.get("tags") or [])
    for facet in post.get("facets") or []:
        tags += [f["tag"] for f in facet.get("features") or [] if f.get("$type") == "app.bsky.richtext.facet#tag"]
    tags = {str(t).strip().lstrip("#").lower() for t in tags}  # a set, so one post counts a tag once
    if any(blocked(t) for t in tags):  # one adult tag usually means the others belong to it, so skip the whole post
        return []
    # The feed's own clock, cut to the minute so that a row cannot be matched to one exact post.
    minute = datetime.fromtimestamp(event["time_us"] / 1_000_000, timezone.utc).strftime("%Y-%m-%dT%H:%M:00Z")
    return [{"source": "bluesky", "hashtag": t, "language": "en", "time": minute} for t in sorted(tags) if readable(t)]


def live_events(seconds):
    """Yields feed events until the time is up. After a lost connection it continues from the last event."""
    from websockets.exceptions import WebSocketException
    from websockets.sync.client import connect

    ends, last = time.time() + seconds, None
    while time.time() < ends:
        try:
            with connect(FEED + (f"&cursor={last}" if last else ""), open_timeout=10) as feed:
                print("connected to Bluesky", flush=True)
                while (left := ends - time.time()) > 0:
                    event = json.loads(feed.recv(timeout=min(left, 30)))
                    if last and event["time_us"] <= last:
                        continue
                    last = event["time_us"]
                    yield event
        except (WebSocketException, OSError) as error:  # TimeoutError is an OSError
            if time.time() < ends:
                print(f"connection lost ({type(error).__name__}), trying again in 3 s", flush=True)
                time.sleep(3)


def main():
    from confluent_kafka import Producer
    from confluent_kafka.admin import AdminClient, NewTopic

    p = argparse.ArgumentParser()
    p.add_argument("--seconds", type=int, default=60)
    a = p.parse_args()

    admin = AdminClient({"bootstrap.servers": BROKER})
    topic = admin.create_topics([NewTopic(TOPIC, num_partitions=3, replication_factor=1)])
    try:
        topic[TOPIC].result()
        print(f"created topic {TOPIC}")
    except Exception as error:
        if "already exists" not in str(error).lower():
            raise

    producer = Producer({"bootstrap.servers": BROKER, "enable.idempotence": True, "compression.type": "lz4"})
    delivered, failed, seen, posts = 0, [], Counter(), 0

    def on_delivery(error, message):
        nonlocal delivered
        if error:
            failed.append(str(error))
        else:
            delivered += 1

    next_report = time.time() + 10
    for event in live_events(a.seconds):
        posts += 1
        for row in hashtags(event):
            # Keyed by hashtag, so all messages for one tag go to the same partition, in order.
            producer.produce(TOPIC, key=row["hashtag"], value=json.dumps(row), on_delivery=on_delivery)
            seen[row["hashtag"]] += 1
        producer.poll(0)
        if time.time() >= next_report:
            print(f"{posts} posts read, {sum(seen.values())} hashtags sent", flush=True)
            next_report += 10
    producer.flush(30)
    if failed:
        raise SystemExit(f"{len(failed)} messages were not delivered, first error: {failed[0]}")
    markers.metric("posts read", posts)
    markers.metric("hashtags delivered", delivered)
    markers.table("Most used hashtags", ["hashtag", "posts"], seen.most_common(10))


if __name__ == "__main__":
    main()
