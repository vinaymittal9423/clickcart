"""Daily batch: raw JSON in, checked and modelled Parquet out.

Runs unchanged on a laptop, in Docker and as an AWS Glue 5 job (pass --lake s3://bucket/lake).

  raw/      JSON as received
  curated/  typed, de-duplicated rows, partitioned by day
  rejected/ rows that failed a rule, with the reason
  marts/    small tables that answer business questions
"""
import argparse
import json
import time

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

ORDER_SCHEMA = StructType([
    StructField("order_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("product_id", StringType()),
    StructField("quantity", IntegerType()),
    StructField("unit_price", DoubleType()),
    StructField("city", StringType()),
    StructField("status", StringType()),
    StructField("ordered_at", StringType()),
])
CLICK_SCHEMA = """event_id string, session_id string, customer_id string,
                  product_id string, event_type string, event_at string"""
TIME_FORMAT = "yyyy-MM-dd'T'HH:mm:ss'Z'"


# Glue runs this file on its own, so the markers are repeated here instead of imported.
def emit(kind, **payload):
    print(f"@@{kind} {json.dumps(payload, default=str)}", flush=True)


def show(title, df, limit=5):
    # Format timestamps inside Spark; collect() would shift them to the machine's own time zone.
    text = [F.col(c).cast("string") if t == "timestamp" else F.col(c) for c, t in df.dtypes]
    rows = [list(r) for r in df.select(*text).limit(limit).collect()]
    emit("table", title=title, columns=df.columns, rows=rows)


def check_orders(orders, products):
    """Tag every order with the first rule it breaks, or null when it is fine."""
    known = products.select(F.col("product_id").alias("known_product"))
    faults = (
        orders
        .join(F.broadcast(known), orders.product_id == F.col("known_product"), "left")
        .withColumn("ordered_ts", F.try_to_timestamp("ordered_at", F.lit(TIME_FORMAT)))
        .withColumn(
            "fault",
            F.when(F.col("order_id").isNull(), "missing order id")
            .when(F.coalesce(F.col("quantity"), F.lit(0)) <= 0, "quantity not positive")
            .when(F.coalesce(F.col("unit_price"), F.lit(0.0)) <= 0, "price not positive")
            .when(F.col("ordered_ts").isNull(), "unreadable timestamp")
            .when(F.col("known_product").isNull(), "unknown product"),
        )
    )
    # Good copies sort first, so a good copy is never dropped in favour of a bad one.
    copies = Window.partitionBy("order_id").orderBy(F.col("fault").isNotNull(), "ordered_at", "customer_id")
    return (
        faults
        .withColumn("copy", F.row_number().over(copies))
        .withColumn("reject_reason", F.coalesce("fault", F.when(F.col("copy") > 1, F.lit("duplicate order id"))))
        .drop("known_product", "copy", "fault")
    )


def curate(checked, day):
    return (
        checked.where("reject_reason is null")
        .withColumn("amount", F.round(F.col("quantity") * F.col("unit_price"), 2))
        .withColumn("order_date", F.lit(day))
        .drop("reject_reason", "ordered_at")
        .withColumnRenamed("ordered_ts", "ordered_at")
    )


def category_sales(curated, products):
    return (
        curated.join(F.broadcast(products), "product_id")
        .groupBy("order_date", "category")
        .agg(
            F.count("*").alias("orders"),
            F.sum("quantity").alias("units"),
            F.round(F.sum("amount"), 2).alias("revenue"),
        )
        .orderBy(F.desc("revenue"))
    )


def funnel(clicks, products, day):
    """How many sessions viewed, carted and bought each product."""
    def sessions(event):
        return F.countDistinct(F.when(F.col("event_type") == event, F.col("session_id")))

    return (
        clicks.groupBy("product_id")
        .agg(sessions("view").alias("viewed"), sessions("cart").alias("carted"), sessions("purchase").alias("bought"))
        .join(F.broadcast(products.select("product_id", "product_name")), "product_id")
        .select(
            F.lit(day).alias("order_date"), "product_name", "viewed", "carted", "bought",
            F.round(100 * F.col("bought") / F.col("viewed"), 1).alias("conversion_pct"),
        )
        .orderBy(F.desc("conversion_pct"), "product_name")
    )


def build_session():
    return (
        SparkSession.builder.appName("clickcart-daily-batch")
        # Overwrite only the day being processed, so re-running a day never touches the others.
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def run(spark, lake, day):
    lake = lake.rstrip("/")
    started = time.time()

    emit("step", id="read", label="Read raw files", tool="PySpark")
    products = spark.read.json(f"{lake}/raw/products/")
    orders = spark.read.schema(ORDER_SCHEMA).json(f"{lake}/raw/orders/day={day}/")
    clicks = spark.read.schema(CLICK_SCHEMA).json(f"{lake}/raw/clicks/day={day}/")
    customers = spark.read.json(f"{lake}/raw/customers/day={day}/")
    order_count, click_count = orders.count(), clicks.count()
    print(f"read {order_count} orders and {click_count} clicks for {day}")
    emit("metric", name="orders read", value=order_count)
    emit("metric", name="clicks read", value=click_count)
    show("Raw orders", orders.select("order_id", "product_id", "quantity", "unit_price", "ordered_at"))

    emit("step", id="check", label="Check and de-duplicate", tool="PySpark")
    checked = check_orders(orders, products).cache()
    rejected = checked.where("reject_reason is not null").withColumn("order_date", F.lit(day))
    rejected_count = rejected.count()
    print(f"rejected {rejected_count} of {order_count} orders")
    emit("metric", name="orders rejected", value=rejected_count)
    emit("metric", name="orders accepted", value=order_count - rejected_count)
    show("Why rows were rejected", rejected.groupBy("reject_reason").count().orderBy(F.desc("count")), 6)
    if rejected_count > 0.3 * order_count:
        raise SystemExit(f"stopping: {rejected_count} of {order_count} orders were rejected")

    emit("step", id="write", label="Write partitioned Parquet", tool="PySpark")
    curated = curate(checked, day)
    curated.repartition(2).write.mode("overwrite").partitionBy("order_date").parquet(f"{lake}/curated/orders")
    rejected.coalesce(1).write.mode("overwrite").partitionBy("order_date").json(f"{lake}/rejected/orders")
    (customers.coalesce(1).withColumn("load_date", F.lit(day))
        .write.mode("overwrite").partitionBy("load_date").parquet(f"{lake}/curated/customers"))
    products.coalesce(1).write.mode("overwrite").parquet(f"{lake}/curated/products")
    stored = spark.read.parquet(f"{lake}/curated/orders")
    day_rows = stored.where(F.col("order_date") == day).count()
    print(f"curated/orders now holds {day_rows} rows for {day}")
    emit("metric", name=f"rows stored for {day}", value=day_rows)
    emit("metric", name="days in the table", value=stored.select("order_date").distinct().count())
    show("Curated orders", curated.select("order_id", "product_id", "quantity", "amount", "ordered_at"))

    emit("step", id="marts", label="Build business tables", tool="PySpark")
    sales = category_sales(curated, products)
    sales.coalesce(1).write.mode("overwrite").partitionBy("order_date").parquet(f"{lake}/marts/category_sales")
    show("Sales by category", sales, 4)
    conversion = funnel(clicks, products, day)
    conversion.coalesce(1).write.mode("overwrite").partitionBy("order_date").parquet(f"{lake}/marts/product_funnel")
    show("Best converting products", conversion.drop("order_date"), 5)
    print(f"finished in {time.time() - started:.1f} s")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--day", required=True)
    p.add_argument("--lake", default="lake")
    args, _ = p.parse_known_args()  # Glue adds arguments of its own
    spark = build_session()
    spark.sparkContext.setLogLevel("WARN")
    run(spark, args.lake, args.day)


if __name__ == "__main__":
    main()
