"""Runs a scenario for real and saves what happened as a replay for the website.

  python recorder/record.py list
  python recorder/record.py spark_batch

Only the output of an actual run is saved. If any command fails, nothing is written.
"""
import argparse
import json
import os
import platform
import re
import subprocess
import sys
import threading
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "web/public/recordings"
PYTHON = os.environ.get("CLICKCART_PYTHON", sys.executable)
AIRFLOW = os.environ.get("CLICKCART_AIRFLOW", "airflow")
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1"
DAY = (date.today() - timedelta(days=1)).isoformat()
MAX_LOG_LINES = 40
MARKER = re.compile(r"@@(step|metric|table|skipped) (\{.*\})\s*$")
# Airflow lines look like: 2026-12-22T18:08:29Z [info     ] Task started   [some.logger] key=value ...
AIRFLOW_LINE = re.compile(r"^\S+Z \[\w+\s*\]\s+(.*?)\s+\[[\w.]+\](?:.*?(new_state=\w+))?")
SECRET = re.compile(r"(AKIA|ASIA)[A-Z0-9]{16}|\b\d{12}\b")


def step(step_id, label, tool, *command, background=False):
    return {"id": step_id, "label": label, "tool": tool, "command": [str(c) for c in command], "background": background}


def generate(day):
    return step("generate", "Create the day's data", "Python", PYTHON, "-m", "pipeline.generate", "--day", day)


def batch(day):
    return step("spark", "Start Spark", "PySpark", PYTHON, "spark/batch_job.py", "--day", day)


PREVIOUS = (date.fromisoformat(DAY) - timedelta(days=1)).isoformat()
SCENARIOS = {
    "spark_batch": [generate(DAY), batch(DAY)],
    "rerun_day": [
        step("first", "Process a day", "PySpark", PYTHON, "spark/batch_job.py", "--day", PREVIOUS),
        step("second", "Process the same day again", "PySpark", PYTHON, "spark/batch_job.py", "--day", PREVIOUS),
    ],
    "airflow_day": [step("airflow", "Start the DAG run", "Airflow", AIRFLOW, "dags", "test", "clickcart_daily", DAY)],
    "kafka_stream": [
        step("consume", "Keep a live funnel", "Spark Structured Streaming", "spark-submit", "--packages", KAFKA_PACKAGE,
             "streaming/stream_job.py", "--seconds", 60, "--checkpoint", f"/tmp/clickcart-{int(time.time())}",
             background=True),
        step("produce", "Send click events", "Kafka", PYTHON, "-m", "streaming.producer"),
    ],
    "snowflake_load": [step("connect", "Connect", "Snowflake", PYTHON, "snowflake/load.py", "load", "--day", DAY)],
    "aws_labs": [step("labs", "Check the lab stack", "AWS", PYTHON, "aws/labs.py", "demo", "--day", DAY)],
}
# These need the day's data to exist first. It is prepared before the clock starts.
PREPARE = {"rerun_day": [generate(PREVIOUS)["command"]]}


class Recording:
    def __init__(self):
        self.started, self.steps, self.lock = time.time(), [], threading.Lock()

    def now(self):
        return round((time.time() - self.started) * 1000)

    def open(self, spec):
        entry = {"id": spec["id"], "label": spec["label"], "tool": spec["tool"], "start_ms": self.now(),
                 "end_ms": None, "status": "done", "metrics": {}, "table": None, "log": []}
        with self.lock:
            self.steps.append(entry)
        return entry

    def follow(self, spec, process):
        """Read one command's output. A step marker closes the current step and opens the next."""
        entry = self.open(spec)
        for line in process.stdout:
            line = re.sub(r"\x1b\[[0-9;]*m", "", line.rstrip())
            marker = MARKER.search(line)
            if marker:
                kind, body = marker.group(1), json.loads(marker.group(2))
                if kind == "step":
                    entry["end_ms"] = self.now()
                    entry = self.open(body)
                elif kind == "metric":
                    entry["metrics"][body["name"]] = body["value"]
                elif kind == "table":
                    entry["table"] = body
                else:
                    entry["status"], entry["note"] = "skipped", body["reason"]
            elif line.strip() and len(entry["log"]) < MAX_LOG_LINES:
                airflow = AIRFLOW_LINE.match(line)
                if airflow:
                    line = " ".join(part for part in airflow.groups() if part)
                clean = SECRET.sub("[hidden]", line.strip().replace(str(ROOT), "."))
                entry["log"].append({"at_ms": self.now(), "text": clean[:220]})
        entry["end_ms"] = self.now()


def git_commit():
    result = subprocess.run(["git", "rev-parse", "--short", "HEAD"], cwd=ROOT, capture_output=True, text=True)
    return result.stdout.strip() or None


def record(name):
    env = {**os.environ, "PYTHONPATH": str(ROOT), "PYTHONUNBUFFERED": "1", "CLICKCART_HOME": str(ROOT)}
    for command in PREPARE.get(name, []):
        subprocess.run(command, cwd=ROOT, env=env, check=True, stdout=subprocess.DEVNULL)
    recording, running = Recording(), []
    error_file = ROOT / "recorder/last-errors.log"
    with error_file.open("w") as errors:
        for spec in SCENARIOS[name]:
            print(f"$ {' '.join(spec['command'])}")
            process = subprocess.Popen(spec["command"], cwd=ROOT, env=env, text=True, stdout=subprocess.PIPE, stderr=errors)
            thread = threading.Thread(target=recording.follow, args=(spec, process))
            thread.start()
            running.append((spec, process, thread))
            if not spec["background"]:
                thread.join()
                if process.wait():
                    break
        for spec, process, thread in running:
            if spec["background"] and any(p.poll() for s, p, _ in running if s is not spec):
                process.terminate()
            thread.join()
            process.wait()
    failed = [spec["id"] for spec, process, _ in running if process.returncode]
    if failed:
        print("".join(error_file.read_text().splitlines(keepends=True)[-25:]), file=sys.stderr)
        sys.exit(f"{', '.join(failed)} failed, so no replay was saved. Full output: {error_file}")
    result = {
        "id": name, "recorded_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "environment": f"{os.environ.get('CLICKCART_ENVIRONMENT', 'Local')}, Python {platform.python_version()}",
        "commit": git_commit(), "commands": [" ".join(Path(s["command"][0]).name if i == 0 else c
                                             for i, c in enumerate(s["command"])) for s in SCENARIOS[name]],
        "duration_ms": recording.now(), "steps": recording.steps,
    }
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / f"{name}.json").write_text(json.dumps(result, indent=1), encoding="utf-8")
    print(f"saved web/public/recordings/{name}.json ({result['duration_ms'] / 1000:.1f} s, {len(result['steps'])} steps)")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("scenario", choices=["list", *SCENARIOS])
    name = p.parse_args().scenario
    if name != "list":
        return record(name)
    for scenario in SCENARIOS:
        file = OUT / f"{scenario}.json"
        when = json.loads(file.read_text())["recorded_at"] if file.exists() else "not recorded yet"
        print(f"{scenario:16} {when}")


if __name__ == "__main__":
    main()
