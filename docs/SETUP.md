# Set-up guide

Work through the parts in order. After part 1 you already have a public link; each later part adds to it.
In Claude Code, type `/next-step` and it will find where you are and help with the next part.

| Part | What you get | Can it cost money? |
|---|---|---|
| 1. Publish | Public website with the Spark and Airflow replays | No |
| 2. AWS | The live buttons work | Very little: pay per use, 30 runs a day at most |
| 3. Docker | Your own recordings, and the Kafka replay | No |
| 4. Snowflake | The warehouse replay | Uses trial credit |
| 5. AWS labs | Glue, EMR, Kinesis and Redshift replay | **Yes, until you delete them** |

## Before you start
- Install Git, Python 3.12 or newer, Node 22 or newer, Docker Desktop, VS Code with Claude Code, and the AWS CLI.
- Open this folder in VS Code. Run `python -m venv .venv`, activate it, then `pip install -r requirements.txt`.
- On Windows, run the Spark parts inside Docker (part 3). Spark on Windows itself needs extra files.

## 1. Publish the website
1. Fill in `web/lib/profile.ts`: your name, links and the GitHub address you are about to create.
2. Create an empty **public** repository called `clickcart` on GitHub. Then:
   ```
   git init -b main
   git add .
   git commit -m "ClickCart data platform"
   git remote add origin https://github.com/YOUR-NAME/clickcart.git
   git push -u origin main
   ```
3. In Vercel, choose **Add New, Project**, import the repository, name the project `clickcart`, set **Root Directory** to `web`, and deploy.

The live buttons are off for now. Every push to `main` updates the site.

## 2. Connect AWS
**Account.** If yours is on the AWS *Free plan*, it closes after six months or when the credits run out, and the live buttons stop with it. Switch to the Paid plan before then if you want the link on your resume to keep working.

1. Sign in from the terminal with an administrator user, not the root user: `aws configure sso`, or `aws configure`. Check with `aws sts get-caller-identity`.
2. Deploy, with your own email:
   ```
   python aws/deploy.py up --region ap-south-1 --email you@example.com
   ```
   Confirm the subscription email from AWS, so failed-run alerts reach you. A budget alert is set at 20% of $5.
3. Let the website in. `YOUR-TEAM` is the first part of your Vercel address, `vercel.com/YOUR-TEAM/clickcart`:
   ```
   python aws/deploy.py up --region ap-south-1 --vercel-team YOUR-TEAM
   ```
   If you named the Vercel project something else, add `--vercel-project THAT-NAME`.
4. In Vercel, open **Settings, Environment Variables** and add the `AWS_ROLE_ARN` and `AWS_REGION` that were printed, for Production. In the project's OIDC settings, the issuer mode should be **Team**.
5. In **Deployments**, redeploy the latest one. Press all four buttons.

If a button says that AWS did not answer, look at the function log in Vercel. "Not authorized to perform sts:AssumeRoleWithWebIdentity" means the team or project name does not match step 3.

## 3. Record Airflow, Spark and Kafka yourself
The replays that came with this project were recorded where the code was written. Replace them with your own, so that everything on the site is a run you did.

1. Copy `.env.example` to `.env`. Fill in the region and `LAKE_BUCKET` (from `python aws/deploy.py status`).
2. Start everything. The first build downloads several gigabytes:
   ```
   docker compose up -d --build
   ```
3. Airflow is at http://localhost:8080. The user is `admin`; the password is in `docker compose logs airflow`.
4. Record. Each command prints where it saved the replay:
   ```
   docker compose run --rm tools python recorder/record.py spark_batch
   docker compose run --rm tools python recorder/record.py rerun_day
   docker compose run --rm tools python recorder/record.py kafka_stream
   docker compose exec airflow python recorder/record.py airflow_day
   ```
   With `LAKE_BUCKET` set, the Airflow run also uploads the day to S3, which part 4 needs.
5. Commit and push. New replays appear on the site by themselves.

## 4. Load Snowflake
A trial lasts 30 days. The replay keeps working after it ends, so record before then.

1. Make a key pair (Git Bash on Windows has `openssl`):
   ```
   mkdir keys
   openssl genrsa 2048 | openssl pkcs8 -topk8 -nocrypt -out keys/snowflake.p8
   openssl rsa -in keys/snowflake.p8 -pubout -out keys/snowflake.pub
   ```
   `keys/` is ignored by Git. Never share the `.p8` file.
2. In Snowflake, run `ALTER USER YOUR_USER SET RSA_PUBLIC_KEY='...'` with the text of `snowflake.pub`, without its first and last line.
3. Fill in the Snowflake lines of `.env`, then:
   ```
   docker compose run --rm tools python snowflake/load.py setup
   ```
   It prints an `aws/deploy.py` command. Run that in your normal terminal, adding `--region ap-south-1`. It lets Snowflake read the bucket.
4. Record the DAG again (part 3, step 4), which now loads Snowflake too. Then record the load by itself:
   ```
   docker compose run --rm tools python recorder/record.py snowflake_load
   ```
   To show a customer's history, load two days: `docker compose exec airflow airflow dags test clickcart_daily 2026-12-20`, then a later day. Use the order oldest first.

## 5. Record the paid AWS labs
**Redshift, EMR and Glue bill while they work, and Kinesis bills for as long as it exists.** Do this in one sitting.

```
python aws/labs.py up --region ap-south-1
docker compose run --rm tools python recorder/record.py aws_labs
python aws/labs.py down --region ap-south-1
```

Then check in the AWS console, under CloudFormation, that `clickcart-labs` is gone. Some services need to be enabled on a new account, or may not be available on the Free plan; the error will name the one.

## Taking it all down
`python aws/deploy.py down` removes the live stack. The two `clickcart-` buckets stay: empty and delete them in the S3 console.

## Before you share the link
- [ ] Every replay is one you recorded
- [ ] All four live buttons work in a private browser window and on a phone
- [ ] `clickcart-labs` is deleted, and AWS Billing shows what you expect
- [ ] You can explain every row of the "Choices" table in the README. `/explain step functions` in Claude Code helps you practise
