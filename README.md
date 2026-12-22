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

  airflow[Airflow] --> spark[PySpark daily batch] --> curated[(S3 curated)] --> snow[Snowflake star schema]
  clicks[Click events] --> kafka[Kafka] --> stream[Spark Structured Streaming]
```

Paid labs run the same Spark file on **Glue** and **EMR Serverless**, stream clicks through **Kinesis and Firehose**, and load **Redshift Serverless**. They are created, recorded and deleted.

## Choices worth asking about

| Choice | Reason |
|---|---|
| Rejected rows are stored with a reason | A dropped row is a silent error. A stored one can be fixed and replayed |
| The run stops above 30% bad rows | Late numbers are better than wrong ones |
| Partition projection, no crawler | Athena works out the folder from the run id, so there is nothing to schedule or repair |
| Every day can be re-run safely | Spark replaces one partition, Snowflake merges by order id |
| Customer history kept as type 2 rows | Sales by city use the city the customer lived in on that day |
| Limits enforced in AWS, not in the site | The site's role can call one function, so the limits cannot be bypassed |

## Try it on your computer

Needs Python 3.12 or newer, Java 17 or 21, and Node 22 or newer.

```
pip install -r requirements.txt
python -m pytest -q tests
```

Set-up from zero to a public link: [docs/SETUP.md](docs/SETUP.md). AWS exam topics: [docs/EXAM-TOPICS.md](docs/EXAM-TOPICS.md).

All data is generated. No real person's data is used.
