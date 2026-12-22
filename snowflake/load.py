"""Snowflake side of the pipeline.

  python snowflake/load.py setup             create warehouse, tables, stage and spending cap (once)
  python snowflake/load.py load --day DAY    copy one day from S3, then merge it into the star schema

Signs in with a key pair. See docs/SETUP.md.
"""
import argparse
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from pipeline import markers  # noqa: E402

HERE = Path(__file__).resolve().parent


def connect(role):
    import snowflake.connector

    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"], user=os.environ["SNOWFLAKE_USER"], role=role,
        private_key_file=os.environ["SNOWFLAKE_PRIVATE_KEY_FILE"],
        private_key_file_pwd=os.environ.get("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"),
        warehouse="CLICKCART_WH", session_parameters={"QUERY_TAG": "clickcart"},
    )


def run_file(connection, name, **values):
    sql = (HERE / name).read_text(encoding="utf-8")
    for key, value in values.items():
        sql = sql.replace("{" + key + "}", value)
    return list(connection.execute_string(sql, remove_comments=True))


def show(cursor, title, sql, parameters=None):
    cursor.execute(sql, parameters)
    markers.table(title, [c[0].lower() for c in cursor.description],
                  [[v if isinstance(v, (int, str)) or v is None else str(v) for v in row] for row in cursor.fetchall()])


def setup(_args):
    import boto3

    account_id = boto3.client("sts").get_caller_identity()["Account"]
    with connect("ACCOUNTADMIN") as connection:
        run_file(connection, "01_setup.sql", account_id=account_id, bucket=os.environ["LAKE_BUCKET"],
                 user=os.environ["SNOWFLAKE_USER"].upper())
        connection.cursor().execute("USE ROLE ACCOUNTADMIN")
        properties = {r[0]: r[2] for r in connection.cursor().execute("DESC INTEGRATION CLICKCART_S3")}
    print("Snowflake is ready. Now let it read the bucket:\n")
    print(f"python aws/deploy.py up --snowflake-user-arn {properties['STORAGE_AWS_IAM_USER_ARN']} "
          f"--snowflake-external-id {properties['STORAGE_AWS_EXTERNAL_ID']}")


def load(args):
    with connect("CLICKCART_LOADER") as connection:
        cursor = connection.cursor()

        def count(table):
            return cursor.execute(f"SELECT COUNT(*) FROM CLICKCART.{table}").fetchone()[0]

        markers.step("copy", "Copy Parquet from S3", "Snowflake")
        before = count("RAW.ORDERS")
        run_file(connection, "02_copy.sql", day=args.day)
        copied = count("RAW.ORDERS") - before
        print(f"copied {copied} rows for {args.day}")
        markers.metric("rows copied", copied)
        show(cursor, "Raw table, straight from S3",
             "SELECT order_id, product_id, quantity, amount, source_file FROM CLICKCART.RAW.ORDERS "
             "WHERE source_file LIKE %s LIMIT 5", (f"%order_date={args.day}%",))

        markers.step("merge", "Merge into the star schema", "Snowflake")
        orders, versions = count("CORE.FACT_ORDER"), count("CORE.DIM_CUSTOMER")
        run_file(connection, "03_merge.sql", day=args.day)
        markers.metric("orders added", count("CORE.FACT_ORDER") - orders)
        markers.metric("customer versions added", count("CORE.DIM_CUSTOMER") - versions)
        print("merged orders, products and customers in one transaction")
        show(cursor, "A customer who moved city, with both versions kept",
             "SELECT customer_id, city, valid_from, valid_to FROM CLICKCART.CORE.DIM_CUSTOMER "
             "QUALIFY COUNT(*) OVER (PARTITION BY customer_id) > 1 ORDER BY customer_id, valid_from LIMIT 6")

        markers.step("mart", "Read the business view", "Snowflake")
        show(cursor, "Sales by category", "SELECT category, orders, units, revenue FROM "
             "CLICKCART.MART.DAILY_CATEGORY_SALES WHERE order_date = %s ORDER BY revenue DESC", (args.day,))


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("command", choices=["setup", "load"])
    p.add_argument("--day")
    args = p.parse_args()
    if args.command == "load" and not args.day:
        p.error("load needs --day")
    {"setup": setup, "load": load}[args.command](args)


if __name__ == "__main__":
    main()
