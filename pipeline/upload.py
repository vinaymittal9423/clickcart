"""Copies one day of curated data to S3, replacing whatever that day held before."""
import argparse
import os
from pathlib import Path

from pipeline import markers


def folders(day):
    return [f"curated/orders/order_date={day}", f"curated/customers/load_date={day}", "curated/products",
            f"marts/category_sales/order_date={day}", f"marts/product_funnel/order_date={day}"]


def upload(s3, bucket, lake, day):
    done = []
    for folder in folders(day):
        prefix = f"lake/{folder}/"
        old = s3.list_objects_v2(Bucket=bucket, Prefix=prefix).get("Contents", [])
        new = {}
        for path in sorted((Path(lake) / folder).glob("*.parquet")):
            new[prefix + path.name] = path.stat().st_size
            s3.upload_file(str(path), bucket, prefix + path.name)
        if not new:
            raise SystemExit(f"nothing to upload in {folder}")
        # Remove the previous version only after the new files are in place.
        stale = [{"Key": o["Key"]} for o in old if o["Key"] not in new]
        if stale:
            s3.delete_objects(Bucket=bucket, Delete={"Objects": stale})
        done.append([prefix, len(new), sum(new.values())])
        print(f"uploaded {len(new)} files to {prefix}")
    return done


def main():
    import boto3

    p = argparse.ArgumentParser()
    p.add_argument("--day", required=True)
    p.add_argument("--lake", default="lake")
    a = p.parse_args()
    done = upload(boto3.client("s3"), os.environ["LAKE_BUCKET"], a.lake, a.day)
    markers.metric("bytes uploaded", sum(row[2] for row in done))
    markers.table("Files in S3", ["folder", "files", "bytes"], done)


if __name__ == "__main__":
    main()
