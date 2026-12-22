export const LIVE = [
  { id: 'clean', title: 'Send a clean delivery', detail: '2,000 good orders go all the way through.' },
  { id: 'bad_rows', title: 'Mix in bad rows', detail: 'About one order in eight is broken. Watch them get set aside.' },
  { id: 'outage', title: 'Break a dependency', detail: 'A lookup fails twice. The pipeline waits and tries again.' },
  { id: 'corrupt', title: 'Send a corrupt delivery', detail: 'Most rows are bad, so the pipeline should refuse to publish.' },
] as const;

export const REPLAYS: Record<string, { title: string; detail: string; tools: string }> = {
  spark_batch: { title: 'Process a full day', detail: '50,000 orders and 250,000 clicks become tables.', tools: 'PySpark' },
  airflow_day: { title: 'Run the daily schedule', detail: 'One DAG run, task by task.', tools: 'Airflow and PySpark' },
  rerun_day: { title: 'Run the same day twice', detail: 'Row counts stay the same the second time.', tools: 'PySpark' },
  kafka_stream: { title: 'Stream live clicks', detail: 'A funnel updates every few seconds.', tools: 'Kafka and Spark Streaming' },
  snowflake_load: { title: 'Load the warehouse', detail: 'Files in S3 become a star schema.', tools: 'Snowflake' },
  aws_labs: { title: 'Same job on Glue and EMR', detail: 'Plus Kinesis in, and Redshift out.', tools: 'Glue, EMR, Kinesis and Redshift' },
};

export const QUESTIONS = [
  { id: 'top_products', label: 'Which products earned the most?' },
  { id: 'city_rank', label: 'What sells best in each city?' },
  { id: 'busy_hours', label: 'When do customers order?' },
  { id: 'rejects', label: 'Why were rows rejected?' },
] as const;

type Info = { label: string; tool: string; explain: string; code: string };

/** Live stations, keyed by Step Functions state name. */
export const STATES: Record<string, Info> = {
  Ingest: { label: 'Receive orders', tool: 'Lambda and S3', code: 'aws/functions/steps.py',
    explain: 'A Lambda function creates this delivery and stores it in S3 exactly as received, compressed. Keeping the original means any later step can be run again.' },
  Validate: { label: 'Check every row', tool: 'Lambda', code: 'pipeline/rules.py',
    explain: 'Six rules run on every order. Rows that fail are stored separately with the reason, so nothing disappears silently.' },
  EnoughGoodRows: { label: 'Decide to go on', tool: 'Step Functions', code: 'aws/state_machine.json',
    explain: 'If more than 30% of the delivery was rejected, the run stops here. Wrong numbers on a dashboard are worse than late ones.' },
  BuildMart: { label: 'Build the sales table', tool: 'Athena and Glue Catalog', code: 'aws/functions/sql/build_category_sales.sql',
    explain: 'Athena joins the clean orders to products with SQL and writes Parquet back to S3. The Glue Data Catalog tells Athena where the files are and what their columns mean.' },
  ReadMart: { label: 'Read it back', tool: 'Athena', code: 'aws/functions/sql/read_category_sales.sql',
    explain: 'The result is queried from the new Parquet files, which proves they can be read. Compare the bytes scanned with the step before.' },
  Publish: { label: 'Publish the result', tool: 'Lambda', code: 'aws/functions/steps.py',
    explain: 'The final numbers are returned to this page.' },
};
export const LIVE_ORDER = ['Ingest', 'Validate', 'EnoughGoodRows', 'BuildMart', 'ReadMart', 'Publish'];

/** Replay stations, keyed by the step id the job printed. */
export const STEPS: Record<string, { explain: string; code: string }> = {
  generate: { code: 'pipeline/generate.py', explain: 'Synthetic orders, clicks, customers and products. The day is the random seed, so the same day always gives the same data.' },
  spark: { code: 'spark/batch_job.py', explain: 'Spark starts up. On a small job, this is a large share of the total time.' },
  first: { code: 'spark/batch_job.py', explain: 'The first pass over the day.' },
  second: { code: 'spark/batch_job.py', explain: 'The same command again. Only this day’s partition is overwritten, so the stored row count should not change.' },
  read: { code: 'spark/batch_job.py', explain: 'Raw JSON is read with a fixed schema, so a surprise in the data cannot change a column’s type.' },
  check: { code: 'spark/batch_job.py', explain: 'The same six rules as the live pipeline, written for Spark. A test compares the two on every commit.' },
  write: { code: 'spark/batch_job.py', explain: 'Clean rows are written as Parquet, partitioned by day. Rejected rows go to their own folder with the reason.' },
  marts: { code: 'spark/batch_job.py', explain: 'Small tables that answer business questions. Products are broadcast to every worker, so the join moves no order data.' },
  airflow: { code: 'airflow/dags/clickcart_daily.py', explain: 'Airflow reads the DAG file and creates a run for the chosen day.' },
  make_data: { code: 'pipeline/generate.py', explain: 'The first task creates the day’s raw data.' },
  spark_batch: { code: 'airflow/dags/clickcart_daily.py', explain: 'The second task starts Spark. Its own steps follow.' },
  upload_to_s3: { code: 'pipeline/upload.py', explain: 'Copies the day’s Parquet files to S3, then removes the previous version of that day.' },
  load_snowflake: { code: 'snowflake/load.py', explain: 'Hands the day over to Snowflake.' },
  consume: { code: 'streaming/stream_job.py', explain: 'Structured Streaming keeps 10-second counts. It drops repeated events, accepts events up to 20 seconds late, and sends unreadable messages to their own topic.' },
  produce: { code: 'streaming/producer.py', explain: 'Clicks are sent to a topic with three partitions. The key is the session, so one visitor’s events stay in order.' },
  connect: { code: 'snowflake/load.py', explain: 'Signs in with a key pair, using a role that can only reach this project.' },
  copy: { code: 'snowflake/02_copy.sql', explain: 'COPY INTO reads Parquet straight from S3 through a storage integration, so no AWS key is stored in Snowflake.' },
  merge: { code: 'snowflake/03_merge.sql', explain: 'A stream supplies only the new rows. Orders are merged by id, and customers who changed get a new version while the old one is kept.' },
  mart: { code: 'snowflake/01_setup.sql', explain: 'The view that a dashboard would read.' },
  labs: { code: 'aws/labs.py', explain: 'Finds the temporary stack that holds these services. It is deleted after recording.' },
  kinesis: { code: 'aws/labs.py', explain: 'Clicks are sent in batches. Kinesis can accept part of a batch, so only the refused records are sent again.' },
  firehose: { code: 'aws/labs.yaml', explain: 'Firehose collects the stream for up to 60 seconds and writes one compressed file to S3.' },
  glue: { code: 'spark/batch_job.py', explain: 'The Spark script that runs in Docker, unchanged, on two Glue workers.' },
  emr: { code: 'aws/labs.py', explain: 'The same script and data on EMR Serverless. Compare its time with the Glue step before it.' },
  redshift: { code: 'aws/redshift.sql', explain: 'COPY loads the Parquet files. Orders are distributed by product and products are copied to every node, so the join stays local.' },
};

/** Which run shows each tool in action. */
export const TOOLS = [
  { name: 'S3', job: 'Holds raw, clean, rejected and final data in separate folders', live: true, code: 'aws/template.yaml' },
  { name: 'Lambda', job: 'Receives and checks each delivery', live: true, code: 'aws/functions/steps.py' },
  { name: 'Step Functions', job: 'Orders the steps, retries failures, stops bad deliveries', live: true, code: 'aws/state_machine.json' },
  { name: 'Glue Data Catalog', job: 'Describes files in S3 as tables', live: true, code: 'aws/template.yaml' },
  { name: 'Athena', job: 'Transforms and queries those files with SQL', live: true, code: 'aws/functions/sql/build_category_sales.sql' },
  { name: 'DynamoDB', job: 'Counts live runs, so the daily limit cannot be passed', live: true, code: 'aws/functions/api.py' },
  { name: 'PySpark', job: 'Processes a full day of orders and clicks', replay: 'spark_batch', code: 'spark/batch_job.py' },
  { name: 'Airflow', job: 'Schedules the daily batch and re-runs past days', replay: 'airflow_day', code: 'airflow/dags/clickcart_daily.py' },
  { name: 'Kafka', job: 'Carries click events to the streaming job', replay: 'kafka_stream', code: 'streaming/producer.py' },
  { name: 'Snowflake', job: 'Star schema with full customer history', replay: 'snowflake_load', code: 'snowflake/03_merge.sql' },
  { name: 'Glue and EMR Serverless', job: 'Run the same Spark job on AWS, for comparison', replay: 'aws_labs', code: 'aws/labs.yaml' },
  { name: 'Kinesis and Redshift', job: 'AWS alternatives to Kafka and Snowflake', replay: 'aws_labs', code: 'aws/labs.py' },
  { name: 'Docker', job: 'Runs Kafka, Airflow and Spark with one command', code: 'docker-compose.yml' },
] as { name: string; job: string; live?: boolean; replay?: string; code: string }[];
