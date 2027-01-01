# One image for Airflow, Spark and the loaders, so every tool sees the same code and versions.
FROM apache/airflow:3.1.5-python3.12
USER root
RUN apt-get update && apt-get install -y --no-install-recommends default-jre-headless procps && apt-get clean && rm -rf /var/lib/apt/lists/*
USER airflow
RUN pip install --no-cache-dir "pyspark==4.0.1" "confluent-kafka>=2.6" "websockets>=14" "snowflake-connector-python>=3.12" boto3
# Download the Kafka connector while building, so runs do not depend on the network.
RUN printf 'from pyspark.sql import SparkSession\nSparkSession.builder.getOrCreate().stop()\n' > /tmp/warm.py \
 && spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 /tmp/warm.py
ENV CLICKCART_HOME=/opt/clickcart PYTHONPATH=/opt/clickcart AIRFLOW__CORE__LOAD_EXAMPLES=False AIRFLOW__CORE__DAGS_FOLDER=/opt/clickcart/airflow/dags
WORKDIR /opt/clickcart
