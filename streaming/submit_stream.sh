#!/bin/bash
set -e

SPARK_MASTER="${SPARK_MASTER:-spark://spark-master:7077}"
KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-kafka:29092}"

echo "Submitting StreamGuard Spark streaming job to $SPARK_MASTER"

/opt/bitnami/spark/bin/spark-submit \
  --master "$SPARK_MASTER" \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.7.1,org.elasticsearch:elasticsearch-spark-30_2.12:8.11.0 \
  --conf spark.sql.streaming.checkpointLocation=/opt/streamguard/checkpoint \
  /opt/streamguard/streaming/spark_stream.py
