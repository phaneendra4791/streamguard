"""StreamGuard Spark Structured Streaming processor."""

from __future__ import annotations

import json
import logging
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    MapType,
    StringType,
    StructField,
    StructType,
)

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from fraud.engine import FraudEngine
from streaming.event_utils import deterministic_alert_id

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("streamguard.spark")


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

DATA_LAKE_BASE = os.getenv("DATA_LAKE_BASE", "/opt/streamguard/data")
CHECKPOINT_DIR = os.getenv("SPARK_CHECKPOINT_DIR", "/opt/streamguard/checkpoint")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC_EVENTS", "ecommerce.events")
KAFKA_DLQ = os.getenv("KAFKA_TOPIC_DLQ", "ecommerce.events.dlq")
POSTGRES_USER = os.getenv("POSTGRES_USER", "streamguard")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "streamguard_dev")
POSTGRES_DB = os.getenv("POSTGRES_DB", "streamguard")
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_JDBC = os.getenv(
    "POSTGRES_JDBC_URL",
    f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}",
)
ES_URL = os.getenv("ELASTICSEARCH_URL", "http://elasticsearch:9200")
ES_INDEX = os.getenv("ELASTICSEARCH_INDEX_EVENTS", "streamguard-events")

ORDER_EVENT_TYPES = ["order_placed", "payment_completed"]
PAYMENT_EVENT_TYPES = ["payment_completed", "payment_failed", "payment_attempted"]
FRAUD_ENGINE = FraudEngine()


# ---------------------------------------------------------------------------
# Event schema
# ---------------------------------------------------------------------------

EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("event_type", StringType(), False),
        StructField("timestamp", StringType(), False),
        StructField("user_id", StringType(), False),
        StructField("session_id", StringType(), False),
        StructField("product_id", StringType(), True),
        StructField("order_id", StringType(), True),
        StructField("transaction_id", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("payment_method", StringType(), True),
        StructField(
            "device",
            StructType(
                [
                    StructField("device_type", StringType(), True),
                    StructField("os", StringType(), True),
                    StructField("browser", StringType(), True),
                ]
            ),
            True,
        ),
        StructField(
            "geo",
            StructType(
                [
                    StructField("country", StringType(), True),
                    StructField("region", StringType(), True),
                    StructField("city", StringType(), True),
                    StructField("ip_hash", StringType(), True),
                ]
            ),
            True,
        ),
        StructField("attributes", MapType(StringType(), StringType()), True),
        StructField("is_suspicious", BooleanType(), True),
        StructField("fraud_scenario", StringType(), True),
    ]
)


# ---------------------------------------------------------------------------
# Spark session
# ---------------------------------------------------------------------------

def create_spark_session() -> SparkSession:
    packages = ",".join(
        [
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0",
            "org.postgresql:postgresql:42.7.1",
            "org.elasticsearch:elasticsearch-spark-30_2.12:8.11.0",
        ]
    )

    return (
        SparkSession.builder
        .appName("StreamGuard-Processor")
        .config("spark.sql.streaming.checkpointLocation", CHECKPOINT_DIR)
        .config("spark.sql.shuffle.partitions", "6")
        .config("spark.jars.packages", packages)
        .getOrCreate()
    )


# ---------------------------------------------------------------------------
# JDBC helpers
# ---------------------------------------------------------------------------

def _active_spark() -> SparkSession:
    spark = SparkSession.getActiveSession()
    if spark is None:
        raise RuntimeError("No active SparkSession")
    return spark


def _jdbc_connection():
    spark = _active_spark()
    jvm = spark._jvm
    jvm.java.lang.Class.forName("org.postgresql.Driver")
    return jvm.java.sql.DriverManager.getConnection(
        POSTGRES_JDBC,
        POSTGRES_USER,
        POSTGRES_PASSWORD,
    )


def _set_param(stmt, jvm, index: int, value: Any):
    if value is None:
        stmt.setNull(index, jvm.java.sql.Types.NULL)
    elif isinstance(value, bool):
        stmt.setBoolean(index, value)
    elif isinstance(value, int):
        stmt.setInt(index, value)
    elif isinstance(value, float):
        stmt.setDouble(index, value)
    else:
        stmt.setString(index, str(value))


def _execute_many(sql: str, rows: list[tuple[Any, ...]]):
    if not rows:
        return
    spark = _active_spark()
    jvm = spark._jvm
    conn = _jdbc_connection()
    try:
        conn.setAutoCommit(False)
        stmt = conn.prepareStatement(sql)
        try:
            for row in rows:
                for idx, value in enumerate(row, start=1):
                    _set_param(stmt, jvm, idx, value)
                stmt.addBatch()
            stmt.executeBatch()
        finally:
            stmt.close()
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def _dt_iso(value: Any) -> str:
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc).isoformat()
    return str(value)


def _as_dict(value: Any) -> dict[str, Any]:
    if value is None:
        return {}
    if hasattr(value, "asDict"):
        return value.asDict(recursive=True)
    if isinstance(value, dict):
        return value
    return {}


# ---------------------------------------------------------------------------
# Event validation
# ---------------------------------------------------------------------------

def _valid_condition(df):
    supported_types = [
        "user_registered",
        "product_viewed",
        "product_searched",
        "cart_added",
        "checkout_started",
        "payment_attempted",
        "payment_completed",
        "payment_failed",
        "order_placed",
        "order_cancelled",
        "refund_requested",
    ]
    event_time = F.to_timestamp("timestamp")
    return (
        F.col("event_id").isNotNull()
        & F.col("user_id").isNotNull()
        & F.col("session_id").isNotNull()
        & F.col("event_type").isin(supported_types)
        & event_time.isNotNull()
        & (event_time >= F.current_timestamp() - F.expr("INTERVAL 24 HOURS"))
        & (event_time <= F.current_timestamp() + F.expr("INTERVAL 5 MINUTES"))
        & (F.col("amount").isNull() | (F.col("amount") >= 0))
    )


def validate_event(df):
    """Return only valid events; invalid rows are routed by write_dlq_batch."""
    return df.filter(_valid_condition(df))


def invalid_events(df):
    return df.filter(~_valid_condition(df))


def write_dlq_batch(batch_df, batch_id):
    """Publish invalid events to the configured Kafka DLQ topic."""
    if batch_df.isEmpty():
        return

    dlq = batch_df.select(
        F.to_json(
            F.struct(
                F.lit("invalid_event").alias("error_type"),
                F.col("json_str").alias("raw"),
                F.current_timestamp().cast("string").alias("failed_at"),
            )
        ).alias("value")
    )
    (
        dlq.write
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("topic", KAFKA_DLQ)
        .save()
    )
    logger.warning("Published invalid Spark batch %d to DLQ", batch_id)


# ---------------------------------------------------------------------------
# Derived columns
# ---------------------------------------------------------------------------

def add_derived_columns(df):
    """Generate event-time and analytical features."""
    return (
        df
        .withColumn("event_time", F.to_timestamp("timestamp"))
        .withColumn("year", F.year("event_time"))
        .withColumn("month", F.month("event_time"))
        .withColumn("day", F.dayofmonth("event_time"))
        .withColumn("hour", F.hour("event_time"))
        .withColumn("country", F.col("geo.country"))
        .withColumn("region", F.col("geo.region"))
        .withColumn("city", F.col("geo.city"))
        .withColumn("device_type", F.col("device.device_type"))
        .withColumn("device_os", F.col("device.os"))
        .withColumn("browser", F.col("device.browser"))
        .withColumn("product_name", F.col("attributes").getItem("product_name"))
        .withColumn("product_category", F.col("attributes").getItem("product_category"))
        .withColumn("product_price", F.col("attributes").getItem("product_price").cast("double"))
        .withColumn("is_payment", F.col("event_type").isin(PAYMENT_EVENT_TYPES))
        .withColumn("is_order", F.col("event_type").isin(ORDER_EVENT_TYPES))
        .withColumn("is_failed_payment", F.col("event_type") == "payment_failed")
        .withColumn(
            "revenue",
            F.when(
                F.col("event_type").isin(ORDER_EVENT_TYPES),
                F.coalesce(F.col("amount"), F.lit(0.0)),
            ).otherwise(F.lit(0.0)),
        )
    )


# ---------------------------------------------------------------------------
# Windowed metrics
# ---------------------------------------------------------------------------

def compute_windowed_metrics(df):
    """Compute one-minute event metrics using event-time windows."""
    watermarked = df.withWatermark("event_time", "2 minutes")
    return (
        watermarked
        .groupBy(F.window("event_time", "1 minute"))
        .agg(
            F.count("*").alias("events_count"),
            F.sum(F.when(F.col("is_order"), 1).otherwise(0)).alias("orders_count"),
            F.sum("revenue").alias("revenue_total"),
            F.sum(F.when(F.col("is_failed_payment"), 1).otherwise(0)).alias("failed_payments"),
            F.approx_count_distinct("user_id").alias("active_users"),
        )
        .withColumn("window_start", F.col("window.start"))
        .withColumn("window_end", F.col("window.end"))
        .drop("window")
    )


# ---------------------------------------------------------------------------
# Parquet sinks
# ---------------------------------------------------------------------------

def write_raw_batch(batch_df, batch_id):
    """Write deduplicated enriched events to the raw data lake."""
    if batch_df.isEmpty():
        return
    (
        batch_df.write
        .mode("append")
        .partitionBy("year", "month", "day", "hour")
        .parquet(f"{DATA_LAKE_BASE}/raw")
    )
    logger.info("Wrote raw batch %d", batch_id)


def write_processed_batch(batch_df, batch_id):
    """Write deduplicated enriched events to the processed data lake."""
    if batch_df.isEmpty():
        return
    (
        batch_df.write
        .mode("append")
        .partitionBy("year", "month", "day", "hour")
        .parquet(f"{DATA_LAKE_BASE}/processed")
    )
    logger.info("Wrote processed batch %d", batch_id)


# ---------------------------------------------------------------------------
# PostgreSQL sinks
# ---------------------------------------------------------------------------

def write_entities_batch(batch_df, batch_id):
    """Persist event ledger, users, products, orders, and payments to PostgreSQL."""
    if batch_df.isEmpty():
        return

    rows = batch_df.orderBy("event_time").collect()
    conn = _jdbc_connection()
    try:
        conn.setAutoCommit(False)
        jvm = _active_spark()._jvm
        insert_event = conn.prepareStatement(
            """
            INSERT INTO processed_events
            (event_id, event_type, user_id, event_timestamp, product_id, order_id,
             transaction_id, amount, country, region, city, postgres_persisted,
             elasticsearch_indexed, parquet_written, processed_at, updated_at)
            VALUES (?, ?, ?, ?::timestamptz, ?, ?, ?, ?, ?, ?, ?, TRUE, TRUE, TRUE, NOW(), NOW())
            ON CONFLICT (event_id) DO NOTHING
            """
        )
        upsert_user = conn.prepareStatement(
            """
            INSERT INTO users (user_id, registered_at, last_seen, order_count, total_spent)
            VALUES (?, ?::timestamptz, ?::timestamptz, ?, ?)
            ON CONFLICT (user_id) DO UPDATE SET
                registered_at = COALESCE(users.registered_at, EXCLUDED.registered_at),
                last_seen = GREATEST(COALESCE(users.last_seen, EXCLUDED.last_seen), EXCLUDED.last_seen),
                order_count = users.order_count + EXCLUDED.order_count,
                total_spent = users.total_spent + EXCLUDED.total_spent
            """
        )
        upsert_product = conn.prepareStatement(
            """
            INSERT INTO products (product_id, name, category, price, view_count, order_count, revenue)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (product_id) DO UPDATE SET
                name = COALESCE(NULLIF(EXCLUDED.name, ''), products.name),
                category = COALESCE(NULLIF(EXCLUDED.category, ''), products.category),
                price = CASE WHEN EXCLUDED.price > 0 THEN EXCLUDED.price ELSE products.price END,
                view_count = products.view_count + EXCLUDED.view_count,
                order_count = products.order_count + EXCLUDED.order_count,
                revenue = products.revenue + EXCLUDED.revenue
            """
        )
        insert_order = conn.prepareStatement(
            """
            INSERT INTO orders (order_id, user_id, total_amount, status, created_at)
            VALUES (?, ?, ?, 'completed', ?::timestamptz)
            ON CONFLICT (order_id) DO NOTHING
            """
        )
        upsert_payment = conn.prepareStatement(
            """
            INSERT INTO payments (transaction_id, order_id, user_id, amount, status, payment_method, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?::timestamptz)
            ON CONFLICT (transaction_id) DO UPDATE SET
                order_id = COALESCE(EXCLUDED.order_id, payments.order_id),
                amount = GREATEST(payments.amount, EXCLUDED.amount),
                status = CASE
                    WHEN payments.status = 'success' THEN payments.status
                    WHEN EXCLUDED.status = 'success' THEN EXCLUDED.status
                    WHEN EXCLUDED.status = 'failed' THEN EXCLUDED.status
                    ELSE payments.status
                END,
                payment_method = COALESCE(EXCLUDED.payment_method, payments.payment_method)
            """
        )

        try:
            for row in rows:
                event_time = _dt_iso(row.event_time)
                _set_param(insert_event, jvm, 1, row.event_id)
                _set_param(insert_event, jvm, 2, row.event_type)
                _set_param(insert_event, jvm, 3, row.user_id)
                _set_param(insert_event, jvm, 4, event_time)
                _set_param(insert_event, jvm, 5, row.product_id)
                _set_param(insert_event, jvm, 6, row.order_id)
                _set_param(insert_event, jvm, 7, row.transaction_id)
                _set_param(insert_event, jvm, 8, row.amount)
                _set_param(insert_event, jvm, 9, row.country)
                _set_param(insert_event, jvm, 10, row.region)
                _set_param(insert_event, jvm, 11, row.city)
                inserted = insert_event.executeUpdate()
                if inserted == 0:
                    continue

                is_order = 1 if row.event_type in ORDER_EVENT_TYPES else 0
                revenue = float(row.amount or 0.0) if is_order else 0.0
                registered_at = event_time if row.event_type == "user_registered" else None
                _set_param(upsert_user, jvm, 1, row.user_id)
                _set_param(upsert_user, jvm, 2, registered_at)
                _set_param(upsert_user, jvm, 3, event_time)
                _set_param(upsert_user, jvm, 4, is_order)
                _set_param(upsert_user, jvm, 5, revenue)
                upsert_user.executeUpdate()

                if row.product_id:
                    is_view = 1 if row.event_type == "product_viewed" else 0
                    _set_param(upsert_product, jvm, 1, row.product_id)
                    _set_param(upsert_product, jvm, 2, row.product_name or f"Product {row.product_id}")
                    _set_param(upsert_product, jvm, 3, row.product_category or "general")
                    _set_param(upsert_product, jvm, 4, float(row.product_price or row.amount or 0.0))
                    _set_param(upsert_product, jvm, 5, is_view)
                    _set_param(upsert_product, jvm, 6, is_order)
                    _set_param(upsert_product, jvm, 7, revenue)
                    upsert_product.executeUpdate()

                if row.order_id and row.user_id and row.event_type in ORDER_EVENT_TYPES:
                    _set_param(insert_order, jvm, 1, row.order_id)
                    _set_param(insert_order, jvm, 2, row.user_id)
                    _set_param(insert_order, jvm, 3, float(row.amount or 0.0))
                    _set_param(insert_order, jvm, 4, event_time)
                    insert_order.executeUpdate()

                if row.transaction_id and row.user_id and row.event_type in PAYMENT_EVENT_TYPES:
                    status = "success" if row.event_type == "payment_completed" else ("failed" if row.event_type == "payment_failed" else "attempted")
                    _set_param(upsert_payment, jvm, 1, row.transaction_id)
                    _set_param(upsert_payment, jvm, 2, row.order_id)
                    _set_param(upsert_payment, jvm, 3, row.user_id)
                    _set_param(upsert_payment, jvm, 4, float(row.amount or 0.0))
                    _set_param(upsert_payment, jvm, 5, status)
                    _set_param(upsert_payment, jvm, 6, row.payment_method)
                    _set_param(upsert_payment, jvm, 7, event_time)
                    upsert_payment.executeUpdate()
        finally:
            insert_event.close()
            upsert_user.close()
            upsert_product.close()
            insert_order.close()
            upsert_payment.close()
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

    logger.info("Persisted entities for Spark batch %d", batch_id)


def write_metrics_batch(batch_df, batch_id):
    """Write only streaming_metrics columns to PostgreSQL with deterministic IDs."""
    if batch_df.isEmpty():
        return

    metrics_df = batch_df.select(
        F.md5(
            F.concat_ws(
                "|",
                F.col("window_start").cast("string"),
                F.col("window_end").cast("string"),
            )
        ).alias("id"),
        F.col("window_start"),
        F.col("window_end"),
        F.col("events_count").cast("int").alias("events_count"),
        F.col("orders_count").cast("int").alias("orders_count"),
        F.coalesce(F.col("revenue_total"), F.lit(0.0)).cast("double").alias("revenue_total"),
        F.col("failed_payments").cast("int").alias("failed_payments"),
        F.col("active_users").cast("int").alias("active_users"),
    )

    rows = [
        (
            row.id,
            _dt_iso(row.window_start),
            _dt_iso(row.window_end),
            int(row.events_count or 0),
            int(row.orders_count or 0),
            float(row.revenue_total or 0.0),
            int(row.failed_payments or 0),
            int(row.active_users or 0),
        )
        for row in metrics_df.collect()
    ]

    _execute_many(
        """
        INSERT INTO streaming_metrics
        (id, window_start, window_end, events_count, orders_count,
         revenue_total, failed_payments, active_users, created_at)
        VALUES (?, ?::timestamptz, ?::timestamptz, ?, ?, ?, ?, ?, NOW())
        ON CONFLICT (id) DO UPDATE SET
            window_start = EXCLUDED.window_start,
            window_end = EXCLUDED.window_end,
            events_count = EXCLUDED.events_count,
            orders_count = EXCLUDED.orders_count,
            revenue_total = EXCLUDED.revenue_total,
            failed_payments = EXCLUDED.failed_payments,
            active_users = EXCLUDED.active_users
        """,
        rows,
    )

    _execute_many(
        """
        INSERT INTO stream_status
        (component, status, last_event_at, events_processed, errors_count, updated_at)
        VALUES ('spark', 'running', NOW(), 0, 0, NOW())
        ON CONFLICT (component) DO UPDATE SET
            status = 'running',
            last_event_at = NOW(),
            updated_at = NOW()
        """,
        [()],
    )

    logger.info("Wrote metrics batch %d", batch_id)


# ---------------------------------------------------------------------------
# Fraud alert sink
# ---------------------------------------------------------------------------

def _row_to_event(row) -> dict[str, Any]:
    return {
        "event_id": row.event_id,
        "event_type": row.event_type,
        "timestamp": row.timestamp,
        "user_id": row.user_id,
        "session_id": row.session_id,
        "product_id": row.product_id,
        "order_id": row.order_id,
        "transaction_id": row.transaction_id,
        "amount": row.amount,
        "currency": row.currency,
        "payment_method": row.payment_method,
        "device": _as_dict(row.device),
        "geo": _as_dict(row.geo),
        "attributes": _as_dict(row.attributes),
        "is_suspicious": bool(row.is_suspicious),
        "fraud_scenario": row.fraud_scenario,
    }


def write_fraud_alerts_batch(batch_df, batch_id):
    """Generate fraud alerts using the shared Python FraudEngine.

    Spark evaluates rows on the driver in event-time order per micro-batch. That
    preserves the Python engine's scoring semantics for local controlled
    scenarios; cross-batch state still follows Spark's arrival/checkpoint order.
    """
    if batch_df.isEmpty():
        return

    alerts = []
    for row in batch_df.orderBy("event_time").collect():
        event = _row_to_event(row)
        event_ts = row.event_time.replace(tzinfo=timezone.utc).timestamp()
        alert = FRAUD_ENGINE.score_event(
            event,
            deterministic_alert_id(event["event_id"]),
            event_ts,
        )
        if alert:
            alerts.append(
                (
                    alert.alert_id,
                    alert.event_id,
                    alert.user_id,
                    alert.transaction_id,
                    alert.risk_score,
                    alert.risk_level.value,
                    "|".join(alert.reasons),
                    alert.event_type,
                    alert.amount,
                    alert.timestamp,
                    alert.fraud_scenario,
                )
            )

    _execute_many(
        """
        INSERT INTO fraud_alerts
        (alert_id, event_id, user_id, transaction_id, risk_score, risk_level,
         reasons, event_type, amount, timestamp, fraud_scenario)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (alert_id) DO UPDATE SET
            risk_score = EXCLUDED.risk_score,
            risk_level = EXCLUDED.risk_level,
            reasons = EXCLUDED.reasons,
            fraud_scenario = EXCLUDED.fraud_scenario
        """,
        alerts,
    )

    if alerts:
        logger.info("Wrote %d fraud alerts for Spark batch %d", len(alerts), batch_id)


# ---------------------------------------------------------------------------
# Elasticsearch sink
# ---------------------------------------------------------------------------

def write_to_elasticsearch_batch(batch_df, batch_id):
    """Index searchable events into Elasticsearch using event_id as document ID."""
    if batch_df.isEmpty():
        return

    es_df = batch_df.select(
        "event_id",
        "event_type",
        "timestamp",
        "event_time",
        "user_id",
        "session_id",
        "product_id",
        "order_id",
        "transaction_id",
        "amount",
        "currency",
        "payment_method",
        "country",
        "region",
        "city",
        "device_type",
        "device_os",
        "browser",
        "product_name",
        "product_category",
        "is_suspicious",
        "fraud_scenario",
    )

    es_nodes = ES_URL.replace("http://", "", 1).replace("https://", "", 1).rstrip("/")
    (
        es_df.write
        .format("org.elasticsearch.spark.sql")
        .option("es.resource", ES_INDEX)
        .option("es.nodes", es_nodes)
        .option("es.nodes.wan.only", "true")
        .option("es.mapping.id", "event_id")
        .mode("append")
        .save()
    )
    logger.info("Indexed Elasticsearch batch %d", batch_id)


# ---------------------------------------------------------------------------
# Main streaming application
# ---------------------------------------------------------------------------

def main():
    logger.info("Starting StreamGuard Spark Structured Streaming")
    logger.info("Kafka: %s topic=%s", KAFKA_BOOTSTRAP, KAFKA_TOPIC)
    logger.info("Data lake: %s", DATA_LAKE_BASE)

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    raw_kafka = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed = (
        raw_kafka
        .select(F.col("value").cast("string").alias("json_str"))
        .withColumn("data", F.from_json(F.col("json_str"), EVENT_SCHEMA))
        .select("json_str", "data.*")
    )

    invalid_query = (
        invalid_events(parsed)
        .writeStream
        .foreachBatch(write_dlq_batch)
        .outputMode("append")
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/dlq")
        .trigger(processingTime="10 seconds")
        .start()
    )

    enriched = (
        add_derived_columns(validate_event(parsed))
        .withWatermark("event_time", "2 minutes")
        .dropDuplicates(["event_id"])
    )

    raw_query = (
        enriched.writeStream
        .foreachBatch(write_raw_batch)
        .outputMode("append")
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/raw")
        .trigger(processingTime="10 seconds")
        .start()
    )

    processed_query = (
        enriched.writeStream
        .foreachBatch(write_processed_batch)
        .outputMode("append")
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/processed")
        .trigger(processingTime="10 seconds")
        .start()
    )

    entities_query = (
        enriched.writeStream
        .foreachBatch(write_entities_batch)
        .outputMode("append")
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/entities")
        .trigger(processingTime="10 seconds")
        .start()
    )

    metrics_query = (
        compute_windowed_metrics(enriched)
        .writeStream
        .foreachBatch(write_metrics_batch)
        .outputMode("update")
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/metrics")
        .trigger(processingTime="30 seconds")
        .start()
    )

    fraud_query = (
        enriched.writeStream
        .foreachBatch(write_fraud_alerts_batch)
        .outputMode("append")
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/fraud")
        .trigger(processingTime="15 seconds")
        .start()
    )

    es_query = (
        enriched.writeStream
        .foreachBatch(write_to_elasticsearch_batch)
        .outputMode("append")
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/elasticsearch")
        .trigger(processingTime="20 seconds")
        .start()
    )

    logger.info("All streaming queries started successfully")
    logger.info("Active queries: %s", [query.id for query in spark.streams.active])
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
