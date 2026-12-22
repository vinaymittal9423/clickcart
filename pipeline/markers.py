"""One-line markers that jobs print so the recorder can turn a run into a replay.

A job stays a normal program: without the recorder, these are just log lines.
"""
import json


def _emit(kind, payload):
    print(f"@@{kind} {json.dumps(payload, default=str)}", flush=True)


def step(step_id, label, tool):
    """Everything printed after this line belongs to the named step."""
    _emit("step", {"id": step_id, "label": label, "tool": tool})


def metric(name, value):
    _emit("metric", {"name": name, "value": value})


def table(title, columns, rows):
    _emit("table", {"title": title, "columns": list(columns), "rows": [list(r) for r in rows]})


def skipped(reason):
    _emit("skipped", {"reason": reason})
