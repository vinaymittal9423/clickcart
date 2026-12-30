# ClickCart data platform

An online shop's orders and clicks, moving through a working data platform. Open the website, press a button and watch it happen.

**Live runs** start a real pipeline on AWS. **Replays** show real recorded runs of the tools that need servers, with their date, logs and row counts.

## How the data flows

```mermaid
flowchart LR
  site[Website on Vercel] -->|OIDC, no stored keys| api[Lambda API with daily limits]
  api --> sfn[Step Functions]
  sfn --> raw[(S3 raw)] --> check[Lambda checks] --> clean[(S3 clean)]
  check --> rejected[(S3 rejected)]
  clean --> athena[Athena and Glue Catalog] --> mart[(S3 marts)]

  airflow[Airflow] --> spark[PySpark daily batch] --> curated[(S3 curated)] --> snow[Snowflake star schema, planned]
  clicks[Click events] --> kafka[Kafka] --> stream[Spark Structured Streaming]
```

**Planned next:** the code is written but has not been run yet for the **Snowflake** load, and for running the same Spark file on **Glue**. **EMR Serverless**, **Redshift Serverless** and **Kinesis with Firehose** were set up by hand in the AWS console, as shown below. The scripted version of those labs has not been run yet.

## EMR Serverless: the same Spark file in the cloud

I ran `spark/batch_job.py`, unchanged, on EMR Serverless with one driver and two executors, reading from and writing to S3. It accepted 48,992 of 50,000 orders for the day. I compared those orders with the ones Docker produced for the same day, and found no differences.

![The EMR Serverless job run showing Success](docs/screenshots/emr-success.png)

The job ran for 74 seconds, after about two minutes waiting for machines. No capacity is kept warm, because a daily batch can wait and idle machines cost money.

## Redshift: the same answer from a second engine

I loaded one day of Spark's output (49,043 orders) from S3 into Redshift Serverless with `COPY`, using an IAM role that can only read the curated folder. Sales by category matched Spark's result exactly.

![Sales by category in Redshift](docs/screenshots/redshift-category-sales.png)

The 16-row product table is copied to every node (`DISTSTYLE ALL`), and orders are distributed by product (`DISTKEY`). The plan shows `DS_DIST_ALL_NONE`: the join moved no data between nodes.

![Query plan showing DS_DIST_ALL_NONE](docs/screenshots/redshift-query-plan.png)

The SQL is in [aws/redshift.sql](aws/redshift.sql).

## Kinesis: streaming on AWS

Kafka carries the clicks in the main project. To compare it with the AWS service, I made a one-shard Kinesis stream, sent a few test clicks from the command line, and connected Firehose to save them in S3.

![Two test clicks in the Kinesis data viewer](docs/screenshots/kinesis-clicks.png)

Both clicks share a partition key, so they went to the same shard and stayed in order. They were sent before Firehose existed, so it did not deliver them: it started from new records. A click sent afterwards reached S3 about a minute later.

## Choices worth asking about

| Choice | Reason |
|---|---|
| Rejected rows are stored with a reason | A dropped row is a silent error. A stored one can be fixed and replayed |
| The run stops above 30% bad rows | Late numbers are better than wrong ones |
| Partition projection, no crawler | Athena works out the folder from the run id, so there is nothing to schedule or repair |
| Every day can be re-run safely | Spark replaces one partition. The Snowflake load (planned) merges by order id |
| Customer history kept as type 2 rows (Snowflake, planned) | Sales by city use the city the customer lived in on that day |
| Limits enforced in AWS, not in the site | The site's role can call one function, so the limits cannot be bypassed |

## Try it on your computer

Needs Python 3.12 or newer, Java 17 or 21, and Node 22 or newer.

```
pip install -r requirements.txt
python -m pytest -q tests
```

Set-up from zero to a public link: [docs/SETUP.md](docs/SETUP.md). AWS exam topics: [docs/EXAM-TOPICS.md](docs/EXAM-TOPICS.md).

All data is generated. No real person's data is used.
