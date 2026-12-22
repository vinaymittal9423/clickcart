# AWS Data Engineer Associate topics in this project

"Live" runs when a visitor presses a button. "Lab" is created, recorded and deleted. "Code" is configured but not shown on the site.

| Exam domain | Topic | Where | How |
|---|---|---|---|
| Ingestion and transformation | Batch ingestion, Lambda | `aws/functions/steps.py` | Live |
| | Orchestration with Step Functions, retries, choices | `aws/state_machine.json` | Live |
| | EventBridge schedule and event rule | `aws/template.yaml` (Nightly, FailedRun) | Code |
| | Airflow, backfills | `airflow/dags/clickcart_daily.py` | Replay |
| | Streaming with Kinesis and Firehose | `aws/labs.yaml` | Lab |
| | Spark on Glue and on EMR Serverless | `spark/batch_job.py`, `aws/labs.py` | Lab |
| | Containers | `docker-compose.yml`, `airflow/Dockerfile` | Code |
| Data stores | S3 layout, partitions, Parquet | `aws/template.yaml`, `spark/batch_job.py` | Live |
| | Glue Data Catalog, partition projection | `aws/template.yaml` | Live |
| | Redshift distribution and sort keys, COPY | `aws/redshift.sql` | Lab |
| | DynamoDB conditional writes, expiry | `aws/functions/api.py` | Live |
| | S3 lifecycle rules and storage classes | `aws/template.yaml` (Lake) | Code |
| | Star schema, type 2 history | `snowflake/` | Replay |
| Operations and support | Athena SQL, workgroup limits | `aws/functions/questions.py` | Live |
| | Data quality, quarantine, circuit breaker | `pipeline/rules.py` | Live |
| | CloudWatch logs, SNS alerts, budget | `aws/template.yaml` | Code |
| | Infrastructure as code, automated tests | `aws/`, `tests/` | Code |
| Security and governance | Least privilege roles, OIDC, external id | `aws/template.yaml` | Live |
| | Encryption at rest, TLS only, no public access | `aws/template.yaml` (Lake, LakePolicy) | Live |
| | Managed secret for Redshift | `aws/labs.yaml` | Lab |

**Not covered here, so study them separately:** Lake Formation permissions, DMS and database migration, MSK, Managed Flink, QuickSight, Macie, VPC networking, DataBrew, AppFlow, OpenSearch, and choosing among RDS, Aurora, Neptune and the other databases.
