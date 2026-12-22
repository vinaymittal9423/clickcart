"""Daily ClickCart batch: make the day's data, process it with Spark, share it with Snowflake.

Every task takes its day from the run's logical date, so clearing a task or backfilling a
past day processes that day again and gives the same result.
"""
import os
import subprocess
import sys
from datetime import datetime, timedelta

from airflow.sdk import dag, get_current_context, task
from airflow.exceptions import AirflowSkipException

HOME = os.environ.get("CLICKCART_HOME", "/opt/clickcart")
sys.path.insert(0, HOME)
from pipeline import markers  # noqa: E402

LAKE = os.environ.get("LAKE", f"{HOME}/lake")
PYTHON = os.environ.get("CLICKCART_PYTHON", sys.executable)


def run(*arguments):
    """Run a job as its own process and pass its output through to the task log."""
    process = subprocess.Popen([PYTHON, *arguments], cwd=HOME, text=True, stdout=subprocess.PIPE,
                               stderr=subprocess.DEVNULL, env={**os.environ, "PYTHONPATH": HOME})
    for line in process.stdout:
        print(line, end="")
    if process.wait():
        raise RuntimeError(f"{' '.join(arguments)} exited with code {process.returncode}")


def day():
    return get_current_context()["logical_date"].date().isoformat()


def skip(reason):
    markers.skipped(reason)
    raise AirflowSkipException(reason)


@dag(
    schedule="37 1 * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(seconds=30), "execution_timeout": timedelta(minutes=20)},
    tags=["clickcart"],
    doc_md=__doc__,
)
def clickcart_daily():
    @task
    def make_data():
        markers.step("make_data", "Task make_data", "Airflow")
        run("-m", "pipeline.generate", "--day", day(), "--lake", LAKE)

    @task
    def spark_batch():
        markers.step("spark_batch", "Task spark_batch", "Airflow")
        run("spark/batch_job.py", "--day", day(), "--lake", LAKE)

    @task
    def upload_to_s3():
        markers.step("upload_to_s3", "Task upload_to_s3", "Airflow")
        if not os.environ.get("LAKE_BUCKET"):
            skip("No S3 bucket was configured for this run")
        run("-m", "pipeline.upload", "--day", day(), "--lake", LAKE)

    @task
    def load_snowflake():
        markers.step("load_snowflake", "Task load_snowflake", "Airflow")
        if not os.environ.get("SNOWFLAKE_ACCOUNT"):
            skip("No Snowflake account was configured for this run")
        run("snowflake/load.py", "load", "--day", day())

    make_data() >> spark_batch() >> upload_to_s3() >> load_snowflake()


clickcart_daily()
