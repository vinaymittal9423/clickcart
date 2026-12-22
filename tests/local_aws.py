"""Runs the real state machine definition and the real Lambda code without an AWS account.

S3 and DynamoDB come from moto. Athena SQL is executed by DuckDB. Step Functions is a small
interpreter for the features our definition uses, which writes history events in the AWS format.
Use it for tests and for local website development. It is not evidence of an AWS run.
"""
import gzip
import json
import os
import re
import sys
import tempfile
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT), str(ROOT / "aws/functions")]
os.environ.update(
    AWS_DEFAULT_REGION="us-east-1", AWS_ACCESS_KEY_ID="test", AWS_SECRET_ACCESS_KEY="test", BUCKET="lake",
    DATABASE="clickcart", WORKGROUP="clickcart", USAGE_TABLE="usage",
    STATE_MACHINE="arn:aws:states:us-east-1:123456789012:stateMachine:clickcart-orders",
)

import boto3  # noqa: E402
import duckdb  # noqa: E402
from moto import mock_aws  # noqa: E402

TABLES = {
    "clean_orders": ("clean/orders", "json"), "rejected_orders": ("rejected/orders", "json"),
    "products": ("ref/products", "json"), "category_sales": ("marts/category_sales", "parquet"),
}

# Same column types as the Glue tables in aws/template.yaml.
ORDER = {"order_id": "VARCHAR", "customer_id": "VARCHAR", "product_id": "VARCHAR", "quantity": "INTEGER",
         "unit_price": "DOUBLE", "city": "VARCHAR", "status": "VARCHAR", "ordered_at": "VARCHAR"}
COLUMNS = {
    "clean_orders": {**ORDER, "amount": "DOUBLE"}, "rejected_orders": {**ORDER, "reject_reason": "VARCHAR"},
    "products": {"product_id": "VARCHAR", "product_name": "VARCHAR", "category": "VARCHAR", "list_price": "DOUBLE"},
}


class FakeAthena:
    def __init__(self, s3):
        self.s3, self.queries, self.lock = s3, {}, threading.Lock()

    def start_query_execution(self, QueryString, WorkGroup):
        query_id = f"q{len(self.queries) + 1}"
        self.queries[query_id] = self._run(QueryString)
        return {"QueryExecutionId": query_id}

    def _run(self, sql):
        run_id = re.search(r"run_id(?: = '|=)(\w+)", sql).group(1)
        started, scanned = time.time(), 0
        with tempfile.TemporaryDirectory() as tmp, self.lock:
            db = duckdb.connect()
            db.execute("CREATE SCHEMA clickcart")
            for name, (prefix, kind) in TABLES.items():
                if f"clickcart.{name}" not in sql:
                    continue
                path = prefix + ("/" if name == "products" else f"/run_id={run_id}/")
                files = []
                for item in self.s3.list_objects_v2(Bucket="lake", Prefix=path).get("Contents", []):
                    scanned += item["Size"]
                    body = self.s3.get_object(Bucket="lake", Key=item["Key"])["Body"].read()
                    file = Path(tmp) / f"{name}{len(files)}.{kind}"
                    file.write_bytes(gzip.decompress(body) if kind == "json" else body)
                    files.append(str(file))
                if files:
                    source = (f"read_json({files}, columns={COLUMNS[name]})" if kind == "json"
                              else f"read_parquet({files})")
                    db.execute(f"CREATE VIEW clickcart.{name} AS SELECT *, '{run_id}' AS run_id FROM {source}")
                else:
                    db.execute(f"CREATE VIEW clickcart.{name} AS SELECT '' AS reject_reason, '' AS run_id WHERE false")
            unload = re.match(r"UNLOAD \((.*)\)\s*TO 's3://lake/([^']+)'", sql.strip(), re.S)
            if unload:
                out = Path(tmp) / "out.parquet"
                db.execute(f"COPY ({unload.group(1)}) TO '{out}' (FORMAT parquet)")
                key = unload.group(2) + "part-0.parquet"
                existing = self.s3.list_objects_v2(Bucket="lake", Prefix=unload.group(2))
                assert "Contents" not in existing, "UNLOAD target must be empty"
                self.s3.put_object(Bucket="lake", Key=key, Body=out.read_bytes())
                columns, rows, types = [], [], []
            else:
                cursor = db.execute(sql)
                columns = [d[0] for d in cursor.description]
                types = [str(d[1]) for d in cursor.description]
                rows = cursor.fetchall()
        return {"columns": columns, "types": types, "rows": rows, "scanned": scanned,
                "ms": round((time.time() - started) * 1000)}

    def get_query_execution(self, QueryExecutionId):
        q = self.queries[QueryExecutionId]
        return {"QueryExecution": {"QueryExecutionId": QueryExecutionId, "Status": {"State": "SUCCEEDED"},
                "Statistics": {"DataScannedInBytes": q["scanned"], "TotalExecutionTimeInMillis": q["ms"]}}}

    def get_query_results(self, QueryExecutionId, MaxResults):
        q = self.queries[QueryExecutionId]
        kind = {"DOUBLE": "double", "BIGINT": "bigint", "HUGEINT": "bigint", "INTEGER": "integer"}
        cells = [q["columns"]] + [[None if v is None else str(v) for v in r] for r in q["rows"]]
        return {"ResultSet": {
            "Rows": [{"Data": [{} if v is None else {"VarCharValue": v} for v in r]} for r in cells[:MaxResults]],
            "ResultSetMetadata": {"ColumnInfo": [{"Name": c, "Type": kind.get(t, "varchar")}
                                                 for c, t in zip(q["columns"], q["types"])]}}}


def _get(path, data, context):
    if path == "$$.State.RetryCount":
        return context["retry"]
    for part in path.removeprefix("$").strip(".").split("."):
        data = data[part] if part else data
    return data


def _fill(template, data, context):
    if isinstance(template, dict):
        return {k.removesuffix(".$"): _get(v, data, context) if k.endswith(".$") else _fill(v, data, context)
                for k, v in template.items()}
    return template


class FakeStepFunctions:
    class exceptions:
        class ExecutionDoesNotExist(Exception):
            pass

    def __init__(self, athena, speed=1.0):
        self.definition = json.loads((ROOT / "aws/state_machine.json").read_text())
        self.athena, self.speed, self.runs = athena, speed, {}

    def start_execution(self, stateMachineArn, name, input):
        run = {"input": input, "status": "RUNNING", "events": [], "cause": None}
        self.runs[name] = run
        run["thread"] = threading.Thread(target=self._execute, args=(run,), daemon=True)
        run["thread"].start()

    def describe_execution(self, executionArn):
        name = executionArn.rsplit(":", 1)[1]
        if name not in self.runs:
            raise self.exceptions.ExecutionDoesNotExist()
        run = self.runs[name]
        return {"status": run["status"], "input": run["input"], **({"cause": run["cause"]} if run["cause"] else {})}

    def get_paginator(self, _operation):
        runs = self.runs

        class Pages:
            def paginate(self, executionArn, includeExecutionData):
                return [{"events": list(runs[executionArn.rsplit(":", 1)[1]]["events"])}]
        return Pages()

    def _call(self, state, data, context):
        import steps
        parameters = _fill(state["Parameters"], data, context)
        if "lambda" in state["Resource"]:
            return {"Payload": json.loads(json.dumps(steps.handler(parameters["Payload"], None)))}
        query = self.athena.start_query_execution(parameters["QueryString"], "clickcart")
        return self.athena.get_query_execution(query["QueryExecutionId"])

    def _execute(self, run):
        def log(kind, **details):
            events = run["events"]
            events.append({"id": len(events) + 1, "previousEventId": len(events), "type": kind,
                           "timestamp": datetime.now(timezone.utc), **details})

        data, name = json.loads(run["input"]), self.definition["StartAt"]
        log("ExecutionStarted")
        while name:
            state = self.definition["States"][name]
            log(f"{state['Type']}StateEntered", stateEnteredEventDetails={"name": name})
            if state["Type"] == "Fail":
                run["cause"] = state["Cause"]
                log("ExecutionFailed")
                run["status"] = "FAILED"
                return
            if state["Type"] == "Choice":
                hit = [c for c in state["Choices"] if _get(c["Variable"], data, {}) > c["NumericGreaterThan"]]
                following = hit[0]["Next"] if hit else state["Default"]
            else:
                context = {"retry": 0}
                while True:
                    log("TaskScheduled")
                    try:
                        result = self._call(state, data, context)
                        break
                    except Exception as error:
                        kind = type(error).__name__
                        log("TaskFailed", taskFailedEventDetails={
                            "error": kind, "cause": json.dumps({"errorMessage": str(error), "errorType": kind})})
                        rule = next((r for r in state.get("Retry", []) if kind in r["ErrorEquals"]), None)
                        if not rule or context["retry"] >= rule["MaxAttempts"]:
                            run["cause"] = str(error)
                            log("ExecutionFailed")
                            run["status"] = "FAILED"
                            return
                        time.sleep(self.speed * rule["IntervalSeconds"] * rule["BackoffRate"] ** context["retry"])
                        context["retry"] += 1
                time.sleep(self.speed * 0.8)
                log("TaskSucceeded")
                data[state["ResultPath"].removeprefix("$.")] = _fill(state["ResultSelector"], result, {})
                following = state.get("Next")
            log(f"{state['Type']}StateExited", stateExitedEventDetails={"name": name, "output": json.dumps(data)})
            name = following
        log("ExecutionSucceeded")
        run["status"] = "SUCCEEDED"


class LocalAws:
    """with LocalAws() as call: call({"action": "start", "scenario": "clean"})"""

    def __init__(self, speed=0.0):
        self.speed = speed

    def __enter__(self):
        self.moto = mock_aws()
        self.moto.start()
        s3 = boto3.client("s3")
        s3.create_bucket(Bucket="lake")
        self.table = boto3.resource("dynamodb").create_table(
            TableName="usage", BillingMode="PAY_PER_REQUEST",
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}])
        import api
        import steps
        self.athena = FakeAthena(s3)
        self.sfn = FakeStepFunctions(self.athena, self.speed)
        self.patches = [mock.patch.object(steps, "s3", s3), mock.patch.object(steps, "athena", self.athena),
                        mock.patch.object(api, "athena", self.athena), mock.patch.object(api, "sfn", self.sfn),
                        mock.patch.object(api, "table", self.table)]
        for patch in self.patches:
            patch.start()
        self.s3 = s3
        self.call = lambda event: json.loads(json.dumps(api.handler(event, None)))
        return self

    def __exit__(self, *_):
        for run in self.sfn.runs.values():
            run["thread"].join(30)
        for patch in self.patches:
            patch.stop()
        self.moto.stop()

    def finish(self, run_id):
        self.sfn.runs[run_id]["thread"].join(30)
        return self.call({"action": "status", "run_id": run_id})["data"]


def serve(port=8787):
    """A stand-in for the API Lambda, so the website's live buttons work before AWS exists."""
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    with LocalAws(speed=1.0) as aws:
        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                event = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                body = json.dumps(aws.call(event)).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_):
                pass

        print(f"Local stand-in for AWS on http://127.0.0.1:{port}", flush=True)
        ThreadingHTTPServer(("127.0.0.1", port), Handler).serve_forever()


if __name__ == "__main__":
    serve()
