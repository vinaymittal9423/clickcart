"""Reads clicks from Kafka and keeps a 10-second funnel up to date with Structured Streaming.

* Unreadable messages go to the clicks.unreadable topic instead of stopping the job.
* Repeated events are dropped by event_id while they are inside the watermark.
* Events up to 20 seconds late still count towards the right window.
* The checkpoint lets a restarted job continue exactly where it stopped.
"""
import argparse
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pipeline import markers

SCHEMA = "event_id string, session_id string, customer_id string, product_id string, event_type string, event_at string"


def parse(messages):
    """messages has a text column called value. Returns (readable events, unreadable messages)."""
    parsed = messages.withColumn("event", F.from_json("value", SCHEMA))
    good = F.col("event.event_id").isNotNull()
    events = (
        parsed.where(good).select("event.*")
        .withColumn("event_at", F.try_to_timestamp("event_at", F.lit("yyyy-MM-dd'T'HH:mm:ss'Z'")))
    )
    return events, parsed.where(~good).select("value")


def funnel(events):
    def count(kind):
        return F.sum(F.when(F.col("event_type") == kind, 1).otherwise(0)).alias(kind)

    return (
        events.withWatermark("event_at", "20 seconds")
        .dropDuplicatesWithinWatermark(["event_id"])
        .groupBy(F.window("event_at", "10 seconds"))
        .agg(count("view"), count("cart"), count("purchase"))
        .select(F.date_format("window.start", "HH:mm:ss").alias("window_start"), "view", "cart", "purchase")
    )


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--seconds", type=int, default=50)
    p.add_argument("--checkpoint", default="lake/checkpoints/funnel")
    a = p.parse_args()
    broker = os.environ.get("KAFKA_BROKER", "localhost:9092")

    spark = (SparkSession.builder.appName("clickcart-stream")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "3")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    messages = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", broker)
                .option("subscribe", "clicks").option("startingOffsets", "earliest")
                .option("maxOffsetsPerTrigger", 3000).load()
                .select(F.col("value").cast("string").alias("value")))
    events, unreadable = parse(messages)
    latest = {}

    def on_batch(frame, batch_id):
        rows = [list(r) for r in frame.orderBy("window_start").collect()]
        latest.update({r[0]: r for r in rows})
        if rows:
            print(f"batch {batch_id}: {len(rows)} windows updated, newest {rows[-1]}")

    counts = (funnel(events).writeStream.outputMode("update").foreachBatch(on_batch)
              .option("checkpointLocation", a.checkpoint).trigger(processingTime="5 seconds").start())
    rejects = (unreadable.writeStream.format("kafka").option("kafka.bootstrap.servers", broker)
               .option("topic", "clicks.unreadable").option("checkpointLocation", a.checkpoint + "-unreadable")
               .trigger(processingTime="5 seconds").start())
    counts.awaitTermination(a.seconds)
    if counts.exception() or rejects.exception():
        raise SystemExit(str(counts.exception() or rejects.exception()))
    counts.stop()
    rejects.stop()

    windows = [latest[k] for k in sorted(latest)]
    markers.metric("windows updated", len(windows))
    markers.metric("events counted", sum(sum(w[1:]) for w in windows))
    markers.table("Live funnel, 10-second windows", ["window_start", "view", "cart", "purchase"], windows[-6:])


if __name__ == "__main__":
    main()
