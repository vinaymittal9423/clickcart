"""Create, update, inspect or delete the live AWS pipeline.

  python aws/deploy.py up --email you@example.com
  python aws/deploy.py up --vercel-team your-team          (adds website access)
  python aws/deploy.py status
  python aws/deploy.py down

Settings you passed before are kept, so later updates only need what changed.
Credentials come from your normal AWS profile. Nothing secret is stored here.
"""
import argparse
import hashlib
import io
import sys
import zipfile
from pathlib import Path

import boto3
from botocore.exceptions import ClientError, WaiterError

ROOT = Path(__file__).resolve().parent.parent
STACK = "clickcart"


def build_zip():
    """Same input always gives the same bytes, so unchanged code causes no redeploy."""
    files = {f"pipeline/{p.name}": p for p in (ROOT / "pipeline").glob("*.py")}
    functions = ROOT / "aws/functions"
    files |= {p.relative_to(functions).as_posix(): p for p in functions.rglob("*") if p.suffix in (".py", ".sql")}
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as z:
        for name in sorted(files):
            info = zipfile.ZipInfo(name, (2026, 1, 1, 0, 0, 0))
            info.external_attr = 0o644 << 16
            z.writestr(info, files[name].read_bytes())
    return buffer.getvalue()


def ensure_code_bucket(session):
    account = session.client("sts").get_caller_identity()["Account"]
    region = session.region_name
    s3 = session.client("s3")
    name = f"clickcart-code-{account}-{region}"
    try:
        s3.head_bucket(Bucket=name)
    except ClientError:
        extra = {} if region == "us-east-1" else {"CreateBucketConfiguration": {"LocationConstraint": region}}
        s3.create_bucket(Bucket=name, **extra)
        s3.put_public_access_block(Bucket=name, PublicAccessBlockConfiguration={
            "BlockPublicAcls": True, "IgnorePublicAcls": True, "BlockPublicPolicy": True, "RestrictPublicBuckets": True})
    return name


def upload(session, bucket, body, prefix, suffix):
    key = f"{prefix}/{hashlib.sha256(body).hexdigest()[:16]}{suffix}"
    session.client("s3").put_object(Bucket=bucket, Key=key, Body=body)
    return key


def describe(cfn):
    try:
        return cfn.describe_stacks(StackName=STACK)["Stacks"][0]
    except ClientError as error:
        if "does not exist" in str(error):
            return None
        raise


def up(session, args):
    cfn = session.client("cloudformation")
    current = describe(cfn)
    if current and current["StackStatus"] == "ROLLBACK_COMPLETE":
        sys.exit("The first deployment failed and left an empty stack. Run 'down' first, then 'up' again.")
    given = {
        "AlertEmail": args.email, "VercelTeam": args.vercel_team, "VercelProject": args.vercel_project,
        "NightlyRun": args.nightly, "SnowflakeUserArn": args.snowflake_user_arn,
        "SnowflakeExternalId": args.snowflake_external_id, "CreateVercelIdentityProvider": args.create_provider,
    }
    if not current and not args.email:
        sys.exit("The first deployment needs --email, so budget alerts have somewhere to go.")
    bucket = ensure_code_bucket(session)
    given["CodeBucket"] = bucket
    given["CodeKey"] = upload(session, bucket, build_zip(), "functions", ".zip")
    given["StateMachineKey"] = upload(
        session, bucket, (ROOT / "aws/state_machine.json").read_bytes(), "state-machine", ".json")
    parameters = [{"ParameterKey": k, "ParameterValue": v} for k, v in given.items() if v is not None]
    if current:
        known = {p["ParameterKey"] for p in current.get("Parameters", [])}
        parameters += [{"ParameterKey": k, "UsePreviousValue": True} for k in known if given.get(k) is None]
    request = dict(StackName=STACK, TemplateBody=(ROOT / "aws/template.yaml").read_text(encoding="utf-8"),
                   Parameters=parameters, Capabilities=["CAPABILITY_NAMED_IAM"])
    try:
        if current:
            cfn.update_stack(**request)
        else:
            cfn.create_stack(**request)
    except ClientError as error:
        if "No updates are to be performed" in str(error):
            print("Already up to date.")
            return status(session, args)
        raise
    print("Deploying. This usually takes two to four minutes.")
    try:
        cfn.get_waiter("stack_update_complete" if current else "stack_create_complete").wait(
            StackName=STACK, WaiterConfig={"Delay": 10, "MaxAttempts": 90})
    except WaiterError:
        for event in cfn.describe_stack_events(StackName=STACK)["StackEvents"]:
            if event["ResourceStatus"].endswith("_FAILED") and "cancelled" not in event.get("ResourceStatusReason", ""):
                print(f"{event['LogicalResourceId']}: {event.get('ResourceStatusReason')}")
        sys.exit("Deployment failed. The reasons are above.")
    status(session, args)


def status(session, _args):
    stack = describe(session.client("cloudformation"))
    if not stack:
        print("Nothing is deployed.")
        return
    print(f"{stack['StackName']}: {stack['StackStatus']} in {session.region_name}")
    outputs = {o["OutputKey"]: o["OutputValue"] for o in stack.get("Outputs", [])}
    for key, value in outputs.items():
        print(f"  {key} = {value}")
    if "WebsiteRoleArn" in outputs:
        print("\nAdd these to Vercel, then redeploy the site:")
        print(f"  AWS_ROLE_ARN={outputs['WebsiteRoleArn']}")
        print(f"  AWS_REGION={session.region_name}")


def down(session, _args):
    cfn = session.client("cloudformation")
    cfn.delete_stack(StackName=STACK)
    cfn.get_waiter("stack_delete_complete").wait(StackName=STACK)
    print("Removed. The lake bucket is kept on purpose: empty and delete it in the S3 console when you no longer need it.")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("command", choices=["up", "status", "down"])
    p.add_argument("--region")
    p.add_argument("--profile")
    p.add_argument("--email")
    p.add_argument("--vercel-team")
    p.add_argument("--vercel-project")
    p.add_argument("--create-provider", choices=["true", "false"])
    p.add_argument("--nightly", choices=["ENABLED", "DISABLED"])
    p.add_argument("--snowflake-user-arn")
    p.add_argument("--snowflake-external-id")
    args = p.parse_args()
    session = boto3.Session(region_name=args.region, profile_name=args.profile)
    if not session.region_name:
        sys.exit("Choose a region with --region, for example --region ap-south-1.")
    {"up": up, "status": status, "down": down}[args.command](session, args)


if __name__ == "__main__":
    main()
