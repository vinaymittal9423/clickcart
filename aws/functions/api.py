"""The only door into AWS from the public website.

The website's role may invoke this function and nothing else, so the daily limits
below cannot be bypassed even if the website itself is compromised.
"""
import json
import os
import re
import time
import uuid
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError

from questions import QUESTIONS
from steps import athena_table

SCENARIOS = {"clean", "bad_rows", "outage", "corrupt"}
RUN_ID = re.compile(r"^r[0-9a-f]{16}$")
LIMITS = {
    "run": (int(os.environ.get("RUNS_PER_DAY", "30")), int(os.environ.get("RUNS_PER_VISITOR", "6"))),
    "ask": (int(os.environ.get("QUESTIONS_PER_DAY", "150")), int(os.environ.get("QUESTIONS_PER_VISITOR", "25"))),
}

sfn = boto3.client("stepfunctions")
athena = boto3.client("athena")
table = boto3.resource("dynamodb").Table(os.environ["USAGE_TABLE"])


class Refused(Exception):
    def __init__(self, code, message):
        super().__init__(message)
        self.code, self.message = code, message


def _count(key, limit):
    """Atomically add one, but only while under the limit."""
    try:
        table.update_item(
            Key={"pk": key},
            UpdateExpression="ADD used :one SET expires_at = :exp",
            ConditionExpression="attribute_not_exists(used) OR used < :limit",
            ExpressionAttributeValues={":one": 1, ":limit": limit, ":exp": int(time.time()) + 3 * 86400},
        )
        return True
    except ClientError as error:
        if error.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return False
        raise


def _spend(kind, visitor):
    day = datetime.now(timezone.utc).date().isoformat()
    site_limit, visitor_limit = LIMITS[kind]
    if not _count(f"{kind}#{day}#visitor#{visitor}", visitor_limit):
        raise Refused("visitor_limit", "You have used today's live runs from this connection.")
    if not _count(f"{kind}#{day}#site", site_limit):
        raise Refused("site_limit", "Today's live runs are used up. They reset at midnight UTC.")


def _execution_arn(run_id):
    if not isinstance(run_id, str) or not RUN_ID.match(run_id):
        raise Refused("bad_request", "That run id is not valid.")
    return os.environ["STATE_MACHINE"].replace(":stateMachine:", ":execution:") + f":{run_id}"


def start(request):
    scenario = request.get("scenario")
    if scenario not in SCENARIOS:
        raise Refused("bad_request", "That scenario does not exist.")
    _spend("run", request.get("visitor", "unknown"))
    run_id = "r" + uuid.uuid4().hex[:16]
    sfn.start_execution(
        stateMachineArn=os.environ["STATE_MACHINE"], name=run_id,
        input=json.dumps({"run_id": run_id, "scenario": scenario}),
    )
    return {"run_id": run_id}


def read_history(events):
    """Turn a Step Functions event history into one entry per state, with retries counted."""
    by_id = {e["id"]: e for e in events}
    states, order = {}, []

    def owner(event):
        while event:
            details = event.get("stateEnteredEventDetails")
            if details:
                return details["name"]
            event = by_id.get(event.get("previousEventId"))
        return None

    for event in events:
        kind = event["type"]
        if kind.endswith("StateEntered"):
            name = event["stateEnteredEventDetails"]["name"]
            states[name] = {"name": name, "status": "running", "attempts": 0, "errors": [],
                            "started_at": event["timestamp"], "output": None}
            order.append(name)
        elif kind == "TaskScheduled":
            states[owner(event)]["attempts"] += 1
        elif kind in ("TaskFailed", "TaskTimedOut"):
            details = event.get("taskFailedEventDetails") or event.get("taskTimedOutEventDetails") or {}
            cause = details.get("cause", "")
            try:
                cause = json.loads(cause).get("errorMessage", cause)
            except (ValueError, AttributeError):
                pass
            states[owner(event)]["errors"].append({"error": details.get("error", ""), "message": str(cause)[:200]})
        elif kind.endswith("StateExited"):
            details = event["stateExitedEventDetails"]
            state = states[details["name"]]
            state.update(status="done", ended_at=event["timestamp"], output=details.get("output"))
        elif kind in ("ExecutionFailed", "ExecutionTimedOut", "ExecutionAborted") and order:
            last = states[order[-1]]
            if last["status"] == "running":
                last.update(status="failed", ended_at=event["timestamp"])
    return [states[name] for name in order]


# Where each state puts its result inside the execution's data.
RESULT_KEYS = {"Ingest": "ingest", "Validate": "validate", "BuildMart": "build", "ReadMart": "read", "Publish": "publish"}


def status(request):
    arn = _execution_arn(request.get("run_id"))
    try:
        execution = sfn.describe_execution(executionArn=arn)
    except sfn.exceptions.ExecutionDoesNotExist:
        raise Refused("not_found", "That run has expired or never existed.")
    pages = sfn.get_paginator("get_execution_history").paginate(executionArn=arn, includeExecutionData=True)
    events = [event for page in pages for event in page["events"]]
    states = []
    for state in read_history(events):
        output = json.loads(state.pop("output") or "{}")
        result = output.get(RESULT_KEYS.get(state["name"]), {}) if isinstance(output, dict) else {}
        end = state.pop("ended_at", None)
        begin = state.pop("started_at")
        state["duration_ms"] = round((end - begin).total_seconds() * 1000) if end else None
        state["metrics"] = dict(result.get("metrics", {}))
        state["table"] = result.get("table")
        if "scanned_bytes" in result:
            state["metrics"]["bytes scanned"] = result["scanned_bytes"]
        states.append(state)
    return {
        "run_id": request["run_id"],
        "scenario": json.loads(execution["input"])["scenario"],
        "status": execution["status"],
        "error": execution.get("cause"),
        "states": states,
    }


def ask(request):
    _execution_arn(request.get("run_id"))
    if request.get("question") not in QUESTIONS:
        raise Refused("bad_request", "That question does not exist.")
    _spend("ask", request.get("visitor", "unknown"))
    title, template = QUESTIONS[request["question"]]
    sql = template.strip().format(database=os.environ["DATABASE"], run_id=request["run_id"])
    query_id = athena.start_query_execution(QueryString=sql, WorkGroup=os.environ["WORKGROUP"])["QueryExecutionId"]
    deadline = time.time() + 20
    while time.time() < deadline:
        query = athena.get_query_execution(QueryExecutionId=query_id)["QueryExecution"]
        state = query["Status"]["State"]
        if state == "SUCCEEDED":
            stats = query.get("Statistics", {})
            return {"sql": sql, "table": athena_table(query_id, title),
                    "took_ms": stats.get("TotalExecutionTimeInMillis"), "scanned_bytes": stats.get("DataScannedInBytes")}
        if state in ("FAILED", "CANCELLED"):
            raise Refused("query_failed", "Athena could not finish that query.")
        time.sleep(0.4)
    athena.stop_query_execution(QueryExecutionId=query_id)
    raise Refused("query_failed", "Athena took longer than 20 seconds, so the query was stopped.")


ACTIONS = {"start": start, "status": status, "ask": ask}


def handler(event, _context):
    try:
        action = ACTIONS.get(event.get("action"))
        if not action:
            raise Refused("bad_request", "Unknown action.")
        return {"ok": True, "data": action(event)}
    except Refused as refusal:
        return {"ok": False, "code": refusal.code, "message": refusal.message}
