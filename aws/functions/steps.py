"""The Lambda behind each Step Functions task. One function, one branch per step."""
import gzip
import json
import os
import time
from datetime import datetime, timedelta, timezone

import boto3

from pipeline import generate, rules

BUCKET = os.environ["BUCKET"]
DATABASE = os.environ["DATABASE"]
WORKGROUP = os.environ["WORKGROUP"]
ORDER_COUNT = int(os.environ.get("ORDER_COUNT", "2000"))
BAD_RATES = {"clean": 0.0, "bad_rows": 0.12, "outage": 0.0, "corrupt": 0.6}

s3 = boto3.client("s3")
athena = boto3.client("athena")


class SourceUnavailable(Exception):
    """Step Functions retries this error by name. Any other error fails the run."""


def _write(key, rows):
    body = gzip.compress("\n".join(json.dumps(r) for r in rows).encode())
    s3.put_object(Bucket=BUCKET, Key=key, Body=body)
    return {"key": key, "rows": len(rows), "bytes": len(body)}


def _read(key):
    body = gzip.decompress(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()).decode()
    return [json.loads(line) for line in body.splitlines() if line]


def _table(title, rows, columns, limit=5):
    return {"title": title, "columns": columns, "rows": [[r.get(c) for c in columns] for r in rows[:limit]]}


def ingest(event):
    run_id, scenario = event["run_id"], event["scenario"]
    day = (datetime.now(timezone.utc) - timedelta(days=1)).date().isoformat()
    # The run id is part of the seed, so every click produces a different set of orders.
    rows = generate.orders(ORDER_COUNT, day, seed=run_id, bad_rate=BAD_RATES[scenario])
    _write("ref/products/products.jsonl.gz", generate.products())
    stored = _write(f"raw/orders/run_id={run_id}/orders.jsonl.gz", rows)
    return {
        **stored,
        "metrics": {"orders received": len(rows), "bytes stored": stored["bytes"]},
        "table": _table("Raw orders, exactly as received", rows,
                        ["order_id", "product_id", "quantity", "unit_price", "ordered_at"]),
    }


def _sql(name, **values):
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "sql", f"{name}.sql")
    with open(path, encoding="utf-8") as f:
        return f.read().format(database=DATABASE, bucket=BUCKET, **values)


def validate(event):
    run_id = event["run_id"]
    if event["scenario"] == "outage" and event["attempt"] < 2:
        raise SourceUnavailable(f"product reference did not answer (attempt {event['attempt'] + 1})")
    rows = _read(f"raw/orders/run_id={run_id}/orders.jsonl.gz")
    known = {p["product_id"] for p in _read("ref/products/products.jsonl.gz")}
    clean, rejected = rules.split(rows, known)
    _write(f"clean/orders/run_id={run_id}/orders.jsonl.gz", clean)
    if rejected:
        _write(f"rejected/orders/run_id={run_id}/orders.jsonl.gz", rejected)
    # Show one example of each problem first, so the sample is not five of the same kind.
    examples = list({r["reject_reason"]: r for r in reversed(rejected)}.values())
    table = (
        _table("One example of each problem", examples,
               ["order_id", "product_id", "quantity", "unit_price", "ordered_at", "reject_reason"], limit=6)
        if rejected else
        _table("Every row passed", clean, ["order_id", "product_id", "quantity", "amount", "ordered_at"])
    )
    return {
        "reject_rate": round(len(rejected) / max(1, len(rows)), 4),
        "metrics": {"orders accepted": len(clean), "orders rejected": len(rejected)},
        "table": table,
        "build_sql": _sql("build_category_sales", run_id=run_id),
        "read_sql": _sql("read_category_sales", run_id=run_id),
    }


def _query(sql, wait_seconds=25):
    """Athena runs the SQL. This only starts it and checks often, because these queries take about a second.

    The limit is below the Lambda timeout, so a slow query ends with a clear error.
    """
    query_id = athena.start_query_execution(QueryString=sql, WorkGroup=WORKGROUP)["QueryExecutionId"]
    deadline = time.monotonic() + wait_seconds
    while time.monotonic() < deadline:
        query = athena.get_query_execution(QueryExecutionId=query_id)["QueryExecution"]
        state = query["Status"]["State"]
        if state == "SUCCEEDED":
            return {"query_id": query_id, "scanned_bytes": query["Statistics"]["DataScannedInBytes"]}
        if state in ("FAILED", "CANCELLED"):
            raise RuntimeError(f"Athena query {state}: {query['Status'].get('StateChangeReason', 'no reason given')}")
        time.sleep(0.2)
    athena.stop_query_execution(QueryExecutionId=query_id)
    raise TimeoutError(f"Athena did not finish within {wait_seconds} seconds")


def build(event):
    return _query(event["sql"])


def read(event):
    return _query(event["sql"])


def athena_table(query_id, title):
    """Athena returns everything as text with a header row. Turn numbers back into numbers."""
    result = athena.get_query_results(QueryExecutionId=query_id, MaxResults=50)["ResultSet"]
    types = [c["Type"] for c in result["ResultSetMetadata"]["ColumnInfo"]]
    raw = [[cell.get("VarCharValue") for cell in row["Data"]] for row in result["Rows"]]
    header, body = raw[0], raw[1:]

    def cast(value, kind):
        if value is None:
            return None
        if kind in ("bigint", "integer", "int"):
            return int(value)
        if kind in ("double", "float", "real") or kind.startswith("decimal"):
            return float(value)
        return value

    return {"title": title, "columns": header, "rows": [[cast(v, t) for v, t in zip(r, types)] for r in body]}


def publish(event):
    table = athena_table(event["query_id"], "Sales by category, from Parquet in S3")
    revenue = table["columns"].index("revenue")
    return {
        "metrics": {"categories": len(table["rows"]), "revenue (INR)": round(sum(r[revenue] for r in table["rows"]))},
        "table": table,
    }


STEPS = {"ingest": ingest, "validate": validate, "build": build, "read": read, "publish": publish}


def handler(event, _context):
    return STEPS[event["step"]](event)
