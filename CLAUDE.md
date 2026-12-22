# ClickCart: working notes for Claude Code

A portfolio data platform. A recruiter opens the website, presses a button and watches data move.
The owner is learning these tools, so explain what a change does and why before making it.

## Map
- `pipeline/` data generator, quality rules, S3 upload. `generate.py` and `rules.py` also run in Lambda: standard library only.
- `spark/batch_job.py` one file that runs in Docker, on Glue and on EMR. It must not import from this repo.
- `streaming/` Kafka producer and Spark Structured Streaming. `airflow/` DAG and shared Docker image.
- `aws/template.yaml` live stack, pay per use. `aws/labs.yaml` paid labs (Kinesis, Glue, EMR, Redshift).
- `snowflake/` SQL and loader. `recorder/record.py` runs a scenario and saves its replay. `web/` Next.js site.

## Commands
- Tests: `python -m pytest -q tests` (Spark tests need Java 17 or 21). Lint: `ruff check .` and `cfn-lint aws/*.yaml`
- Website with a local stand-in for AWS: `python -m tests.local_aws` in one terminal. In another, in `web/`, set
  `LOCAL_AWS_URL=http://127.0.0.1:8787`, run `npm run dev` and open http://localhost:3000
- Deploy the live stack: `python aws/deploy.py up`. Check it: `python aws/deploy.py status`

## Rules
- Never write or edit anything in `web/public/recordings/` by hand. Replays are evidence: only `recorder/record.py` creates them.
- Ask before anything that costs money or deletes data: `aws/deploy.py up|down`, `aws/labs.py up`, Snowflake setup.
- After `aws/labs.py up`, always finish with `aws/labs.py down` and confirm that the stack is gone.
- The quality rules exist in `pipeline/rules.py` and `spark/batch_job.py`. Change both; a test compares them.
- Visitors send a scenario or question key, never SQL. Keep the daily limits in `aws/functions/api.py`, not in the website.
- No keys in the repo. Vercel reaches AWS through OIDC, Snowflake reaches S3 through a role.
- A new Step Functions state also needs an entry in `RESULT_KEYS` (api.py) and in `STATES` and `LIVE_ORDER` (web/lib/scenarios.ts).
