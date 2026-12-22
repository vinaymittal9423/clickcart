"""Short-lived labs for the AWS services that are too costly to leave running.

  python aws/labs.py up                 create Kinesis, Firehose, Glue, EMR Serverless and Redshift
  python recorder/record.py aws_labs    run them once and save the replay
  python aws/labs.py down               delete all of it, so nothing keeps billing

Deploy the main stack first (aws/deploy.py), because the labs use its bucket.
"""
import argparse
import json
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import boto3

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT), str(ROOT / "aws")]
import deploy  # noqa: E402
from pipeline import generate, markers  # noqa: E402

STACK = "clickcart-labs"


def lake_bucket(session):
    stack = deploy.describe(session.client("cloudformation"))
    if not stack:
        sys.exit("Deploy the main stack first: python aws/deploy.py up --email you@example.com")
    return next(o["OutputValue"] for o in stack["Outputs"] if o["OutputKey"] == "LakeBucket")


def up(session, _args):
    code = deploy.ensure_code_bucket(session)
    key = deploy.upload(session, code, (ROOT / "spark/batch_job.py").read_bytes(), "glue", ".py")
    cfn = session.client("cloudformation")
    cfn.create_stack(
        StackName=STACK, TemplateBody=(ROOT / "aws/labs.yaml").read_text(encoding="utf-8"),
        Capabilities=["CAPABILITY_IAM"],
        Parameters=[{"ParameterKey": "LakeBucket", "ParameterValue": lake_bucket(session)},
                    {"ParameterKey": "CodeBucket", "ParameterValue": code},
                    {"ParameterKey": "ScriptKey", "ParameterValue": key}])
    print("Creating the labs. Redshift takes a few minutes.")
    cfn.get_waiter("stack_create_complete").wait(StackName=STACK)
    print("Ready. These bill while they exist, so run 'python aws/labs.py down' when you finish.")


def down(session, _args):
    cfn = session.client("cloudformation")
    cfn.delete_stack(StackName=STACK)
    cfn.get_waiter("stack_delete_complete").wait(StackName=STACK)
    print("Labs deleted.")


def kinesis(session, bucket):
    markers.step("kinesis", "Send clicks to Kinesis", "Kinesis")
    client = session.client("kinesis")
    started = datetime.now(timezone.utc)
    rows = generate.clicks(1000, started.date().isoformat(), seed=str(time.time()))[:2000]
    shards = set()
    for i in range(0, len(rows), 500):
        batch = [{"Data": (json.dumps(r) + "\n").encode(), "PartitionKey": r["session_id"]} for r in rows[i:i + 500]]
        while batch:  # put_records can accept part of a batch, so send the refused part again
            result = client.put_records(StreamName="clickcart-clicks", Records=batch)
            shards |= {r["ShardId"] for r in result["Records"] if "ShardId" in r}
            batch = [b for b, r in zip(batch, result["Records"]) if "ErrorCode" in r]
            if batch:
                time.sleep(1)
        print(f"sent {min(i + 500, len(rows))} clicks")
    markers.metric("clicks sent", len(rows))
    markers.metric("shards used", len(shards))

    markers.step("firehose", "Deliver the stream to S3", "Firehose")
    s3, deadline = session.client("s3"), time.time() + 240
    while time.time() < deadline:
        listing = s3.list_objects_v2(Bucket=bucket, Prefix="labs/clicks/").get("Contents", [])
        files = [o for o in listing if o["LastModified"] >= started]
        if files:
            print(f"Firehose wrote {len(files)} file(s)")
            markers.metric("files written", len(files))
            markers.table("Files from Firehose", ["key", "bytes"], [[f["Key"], f["Size"]] for f in files[:5]])
            return
        time.sleep(5)
    sys.exit("Firehose wrote nothing within 4 minutes")


def glue(session, bucket, day):
    markers.step("glue", "Run the Spark batch on Glue", "Glue")
    s3 = session.client("s3")
    tables = {f"orders/day={day}/orders": generate.orders(50_000, day, bad_rate=0.02, customer_count=5000),
              f"clicks/day={day}/clicks": generate.clicks(60_000, day, customer_count=5000),
              f"customers/day={day}/customers": generate.customers(5000, day=day),
              "products/products": generate.products()}
    for name, rows in tables.items():
        s3.put_object(Bucket=bucket, Key=f"lake/raw/{name}.jsonl", Body="\n".join(map(json.dumps, rows)).encode())
    client = session.client("glue")
    run_id = client.start_job_run(JobName="clickcart-daily-batch", Arguments={"--day": day})["JobRunId"]
    last = None
    while True:
        run = client.get_job_run(JobName="clickcart-daily-batch", RunId=run_id)["JobRun"]
        if run["JobRunState"] != last:
            last = run["JobRunState"]
            print(f"job is {last}")
        if last == "SUCCEEDED":
            markers.metric("seconds of Spark", run["ExecutionTime"])
            markers.metric("workers", run["NumberOfWorkers"])
            return
        if last in ("FAILED", "TIMEOUT", "STOPPED", "ERROR", "EXPIRED"):
            sys.exit(f"Glue job {last}: {run.get('ErrorMessage')}")
        time.sleep(5)


def emr(session, bucket, day):
    """The same script and the same data as the Glue step, so the two can be compared."""
    markers.step("emr", "Run the same batch on EMR Serverless", "EMR Serverless")
    stack = session.client("cloudformation").describe_stacks(StackName=STACK)["Stacks"][0]
    outputs = {o["OutputKey"]: o["OutputValue"] for o in stack["Outputs"]}
    client, app = session.client("emr-serverless"), outputs["EmrApplicationId"]
    size = "--conf spark.executor.cores=2 --conf spark.executor.memory=6g --conf spark.executor.instances=2 " \
           "--conf spark.driver.cores=2 --conf spark.driver.memory=6g --conf spark.dynamicAllocation.enabled=false"
    job = client.start_job_run(
        applicationId=app, executionRoleArn=outputs["EmrRoleArn"], name=f"daily-batch-{day}",
        executionTimeoutMinutes=15,
        jobDriver={"sparkSubmit": {
            "entryPoint": outputs["SparkScript"],
            "entryPointArguments": ["--lake", f"s3://{bucket}/lake", "--day", day], "sparkSubmitParameters": size}},
        configurationOverrides={"monitoringConfiguration": {
            "s3MonitoringConfiguration": {"logUri": f"s3://{bucket}/labs/emr-logs/"}}})["jobRunId"]
    last = None
    while True:
        run = client.get_job_run(applicationId=app, jobRunId=job)["jobRun"]
        if run["state"] != last:
            last = run["state"]
            print(f"job is {last}")
        if last == "SUCCESS":
            break
        if last in ("FAILED", "CANCELLED"):
            sys.exit(f"EMR job {last}: {run.get('stateDetails')}")
        time.sleep(5)
    markers.metric("seconds of Spark", run["totalExecutionDurationSeconds"])
    prefix = f"lake/curated/orders/order_date={day}/"
    files = session.client("s3").list_objects_v2(Bucket=bucket, Prefix=prefix).get("Contents", [])
    markers.table("Parquet files written by EMR", ["key", "bytes"],
                  [[f["Key"].removeprefix("lake/curated/"), f["Size"]] for f in files if f["Size"]][:5])


def redshift(session, bucket, day):
    markers.step("redshift", "Load and query Redshift", "Redshift")
    namespace = session.client("redshift-serverless").get_namespace(namespaceName="clickcart")["namespace"]
    secret = namespace["adminPasswordSecretArn"]
    client = session.client("redshift-data")
    lines = (ROOT / "aws/redshift.sql").read_text().replace("{bucket}", bucket).replace("{day}", day).splitlines()
    statements = [s.strip() for s in "\n".join(x for x in lines if not x.startswith("--")).split(";") if s.strip()]
    result = None
    for sql in statements:
        query = client.execute_statement(WorkgroupName="clickcart", Database="clickcart", SecretArn=secret, Sql=sql)["Id"]
        while (state := client.describe_statement(Id=query))["Status"] not in ("FINISHED", "FAILED", "ABORTED"):
            time.sleep(1)
        if state["Status"] != "FINISHED":
            sys.exit(f"Redshift: {state.get('Error')}")
        print(f"{' '.join(sql.split()[:3])} took {state['Duration'] / 1e6:.0f} ms")
        if state["HasResultSet"]:
            result = client.get_statement_result(Id=query)
    rows = [[next(iter(cell.values())) for cell in row] for row in result["Records"]]
    markers.metric("orders in Redshift", sum(int(r[1]) for r in rows))
    markers.table("Sales by category", [c["name"] for c in result["ColumnMetadata"]], rows)


def demo(session, args):
    bucket = lake_bucket(session)
    kinesis(session, bucket)
    glue(session, bucket, args.day)
    emr(session, bucket, args.day)
    redshift(session, bucket, args.day)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("command", choices=["up", "demo", "down"])
    p.add_argument("--region")
    p.add_argument("--profile")
    p.add_argument("--day", default=(date.today() - timedelta(days=1)).isoformat())
    args = p.parse_args()
    session = boto3.Session(region_name=args.region, profile_name=args.profile)
    if not session.region_name:
        sys.exit("Choose a region with --region, for example --region ap-south-1.")
    {"up": up, "demo": demo, "down": down}[args.command](session, args)


if __name__ == "__main__":
    main()
