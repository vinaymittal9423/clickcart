import json

import pytest

pytest.importorskip("pyspark")
from pipeline import generate, rules  # noqa: E402
from spark import batch_job  # noqa: E402
from streaming import stream_job  # noqa: E402

DAY = "2026-12-01"


@pytest.fixture(scope="module")
def spark():
    session = batch_job.build_session()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def test_spark_and_lambda_agree_on_what_is_bad(spark):
    """The rules exist twice, in Python and in Spark. This keeps them the same."""
    rows = [{**r, "unit_price": float(r["unit_price"])} for r in generate.orders(2000, DAY, bad_rate=0.25)]
    products = generate.products()
    checked = batch_job.check_orders(
        spark.createDataFrame(rows, batch_job.ORDER_SCHEMA), spark.createDataFrame(products))
    found = {r["reject_reason"]: r["count"] for r in checked.groupBy("reject_reason").count().collect()}
    clean, rejected = rules.split(rows, {p["product_id"] for p in products})
    assert found.pop(None) == len(clean)
    expected = {}
    for row in rejected:
        expected[row["reject_reason"]] = expected.get(row["reject_reason"], 0) + 1
    assert found == expected


def test_running_a_day_twice_changes_nothing(spark, tmp_path):
    lake = str(tmp_path)
    for day in ("2026-12-01", "2026-12-02"):
        generate.write_jsonl(f"{lake}/raw/orders/day={day}/o.jsonl", generate.orders(300, day))
        generate.write_jsonl(f"{lake}/raw/clicks/day={day}/c.jsonl", generate.clicks(100, day))
        generate.write_jsonl(f"{lake}/raw/customers/day={day}/c.jsonl", generate.customers(50, day=day))
        generate.write_jsonl(f"{lake}/raw/products/p.jsonl", generate.products())
        batch_job.run(spark, lake, day)
    batch_job.run(spark, lake, "2026-12-01")
    counts = spark.read.parquet(f"{lake}/curated/orders").groupBy("order_date").count().collect()
    assert sorted(r["count"] for r in counts) == [300, 300]


def test_stream_drops_repeats_and_separates_unreadable_messages(spark, tmp_path):
    events = generate.clicks(40, DAY)
    lines = [json.dumps(e) for e in events] + [json.dumps(e) for e in events[:10]] + ["{not json", "hello"]
    (tmp_path / "in").mkdir()
    (tmp_path / "in/a.txt").write_text("\n".join(lines))
    source = spark.readStream.text(str(tmp_path / "in"))
    good, bad = stream_job.parse(source)
    for name, frame in (("funnel", stream_job.funnel(good)), ("bad", bad)):
        mode = "update" if name == "funnel" else "append"
        query = frame.writeStream.format("memory").queryName(name).outputMode(mode).trigger(availableNow=True).start()
        query.awaitTermination(60)
    total = spark.sql("select sum(view + cart + purchase) n from funnel").first()["n"]
    assert total == len(events)
    assert spark.table("bad").count() == 2
