"""
Lightweight Kafka stream processor for local development.

Consumes e-commerce events from Kafka, validates them, persists PostgreSQL
entities and metrics, indexes Elasticsearch documents, and writes real Parquet
records. Kafka offsets are committed only after a valid event reaches every
required sink, or after an invalid/permanently unpersistable event reaches the
DLQ.

Run: python streaming/kafka_processor.py
"""

from __future__ import annotations

import json
import logging
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import psycopg2
from elasticsearch import Elasticsearch, ElasticsearchException
from kafka import KafkaConsumer, KafkaProducer
from kafka.structs import OffsetAndMetadata, TopicPartition
from psycopg2 import DataError, DatabaseError, IntegrityError, InterfaceError, OperationalError

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from fraud.engine import FraudEngine
from fraud.schemas import parse_event
from streaming.event_utils import (
    ORDER_EVENT_TYPES,
    PAYMENT_EVENT_TYPES,
    deterministic_alert_id,
    event_attributes,
    event_geo,
    flatten_event,
    is_event_time_acceptable,
    metric_id,
    minute_window,
    parse_event_datetime,
    revenue_amount,
    safe_event_file_stem,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("streamguard.processor")

ROOT_DIR = Path(__file__).resolve().parent.parent


def _load_local_env():
    env_file = ROOT_DIR / ".env"
    if not env_file.exists():
        return
    for line in env_file.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        key, value = stripped.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


_load_local_env()

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:41922")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC_EVENTS", "ecommerce.events")
KAFKA_TOPIC_DLQ = os.getenv("KAFKA_TOPIC_DLQ", "ecommerce.events.dlq")
KAFKA_GROUP = os.getenv("KAFKA_CONSUMER_GROUP", "streamguard-processor")
POSTGRES_USER = os.getenv("POSTGRES_USER", "streamguard")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "streamguard_dev")
POSTGRES_DB = os.getenv("POSTGRES_DB", "streamguard")
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "41432")
DATABASE_URL = os.getenv(
    "DATABASE_URL",
    f"postgresql://{POSTGRES_USER}:{POSTGRES_PASSWORD}@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}",
)
ES_URL = os.getenv("ELASTICSEARCH_URL", "http://localhost:41601")
ES_INDEX = os.getenv("ELASTICSEARCH_INDEX_EVENTS", "streamguard-events")
DATA_LAKE_BASE = os.getenv("DATA_LAKE_BASE", str(ROOT_DIR / "data"))
MAX_EVENT_LAG_HOURS = float(os.getenv("MAX_EVENT_LAG_HOURS", "24"))
MAX_EVENT_FUTURE_SKEW_SECONDS = int(os.getenv("MAX_EVENT_FUTURE_SKEW_SECONDS", "300"))
PROCESSING_RETRY_DELAY_SECONDS = float(os.getenv("PROCESSING_RETRY_DELAY_SECONDS", "2"))
PROCESSING_MAX_FAST_RETRIES = int(os.getenv("PROCESSING_MAX_FAST_RETRIES", "3"))


class RetryableProcessingError(RuntimeError):
    """The event should be retried from the same Kafka offset."""


class PermanentProcessingError(RuntimeError):
    """The event cannot be persisted as-is and should be sent to the DLQ."""


def _pg_conn():
    url = DATABASE_URL.replace("postgresql+asyncpg://", "postgresql://")
    return psycopg2.connect(url)


class StreamProcessor:
    def __init__(self):
        self.fraud_engine = FraudEngine()
        self.es = Elasticsearch(ES_URL)
        self._dlq_producer: KafkaProducer | None = None
        self._ensure_es_index()
        self.events_processed = 0
        self.errors = 0

    def _ensure_es_index(self):
        try:
            if not self.es.indices.exists(index=ES_INDEX):
                self.es.indices.create(
                    index=ES_INDEX,
                    body={
                        "mappings": {
                            "properties": {
                                "event_id": {"type": "keyword"},
                                "event_type": {"type": "keyword"},
                                "timestamp": {"type": "date"},
                                "event_time": {"type": "date"},
                                "user_id": {"type": "keyword"},
                                "session_id": {"type": "keyword"},
                                "product_id": {"type": "keyword"},
                                "order_id": {"type": "keyword"},
                                "transaction_id": {"type": "keyword"},
                                "amount": {"type": "float"},
                                "currency": {"type": "keyword"},
                                "payment_method": {"type": "keyword"},
                                "country": {"type": "keyword"},
                                "region": {"type": "keyword"},
                                "city": {"type": "keyword"},
                                "device_type": {"type": "keyword"},
                                "device_os": {"type": "keyword"},
                                "browser": {"type": "keyword"},
                                "product_name": {"type": "keyword"},
                                "product_category": {"type": "keyword"},
                                "is_suspicious": {"type": "boolean"},
                                "fraud_scenario": {"type": "keyword"},
                            }
                        }
                    },
                )
        except ElasticsearchException as exc:
            logger.warning("Could not verify Elasticsearch index at startup: %s", exc)

    def _dlq(self) -> KafkaProducer:
        if self._dlq_producer is None:
            self._dlq_producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP.split(","),
                value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
                api_version=(2, 8, 0),
            )
        return self._dlq_producer

    def _send_to_dlq(self, raw: Any, error_type: str, errors: list[str]):
        payload = {
            "error_type": error_type,
            "errors": errors,
            "raw": raw,
            "failed_at": datetime.now(timezone.utc).isoformat(),
        }
        try:
            future = self._dlq().send(KAFKA_TOPIC_DLQ, value=payload)
            future.get(timeout=10)
            self._dlq().flush()
            logger.warning("Sent event to DLQ topic %s: %s", KAFKA_TOPIC_DLQ, errors)
        except Exception as exc:
            raise RetryableProcessingError(f"Failed to publish DLQ record: {exc}") from exc

    def _get_event_state(self, event_id: str) -> dict[str, bool] | None:
        conn = _pg_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT postgres_persisted, elasticsearch_indexed, parquet_written
                    FROM processed_events
                    WHERE event_id = %s
                    """,
                    (event_id,),
                )
                row = cur.fetchone()
                if not row:
                    return None
                return {
                    "postgres_persisted": bool(row[0]),
                    "elasticsearch_indexed": bool(row[1]),
                    "parquet_written": bool(row[2]),
                }
        except (OperationalError, InterfaceError) as exc:
            raise RetryableProcessingError(f"Could not read event ledger: {exc}") from exc
        finally:
            conn.close()

    def _mark_sink_complete(self, event_id: str, column: str):
        if column not in {"elasticsearch_indexed", "parquet_written"}:
            raise ValueError(f"Unsupported sink column: {column}")
        conn = _pg_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    UPDATE processed_events
                    SET {column} = TRUE,
                        processed_at = CASE
                            WHEN postgres_persisted
                             AND (%s = 'elasticsearch_indexed' OR elasticsearch_indexed)
                             AND (%s = 'parquet_written' OR parquet_written)
                            THEN NOW()
                            ELSE processed_at
                        END,
                        last_error = NULL,
                        updated_at = NOW()
                    WHERE event_id = %s
                    """,
                    (column, column, event_id),
                )
            conn.commit()
        except (OperationalError, InterfaceError, DatabaseError) as exc:
            conn.rollback()
            raise RetryableProcessingError(f"Could not mark {column} complete: {exc}") from exc
        finally:
            conn.close()

    def _record_event_error(self, event_id: str, error: str):
        try:
            conn = _pg_conn()
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        UPDATE processed_events
                        SET last_error = %s,
                            updated_at = NOW()
                        WHERE event_id = %s
                        """,
                        (error[:2000], event_id),
                    )
                conn.commit()
            finally:
                conn.close()
        except Exception:
            logger.debug("Unable to record event error for %s", event_id, exc_info=True)

    def _update_stream_status(self, last_event_at: datetime | None = None):
        conn = _pg_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO stream_status (component, status, last_event_at, events_processed, errors_count, updated_at)
                    VALUES ('processor', 'running', %s, %s, %s, NOW())
                    ON CONFLICT (component) DO UPDATE SET
                        status = 'running',
                        last_event_at = COALESCE(EXCLUDED.last_event_at, stream_status.last_event_at),
                        events_processed = EXCLUDED.events_processed,
                        errors_count = EXCLUDED.errors_count,
                        updated_at = NOW()
                    """,
                    (last_event_at, self.events_processed, self.errors),
                )
            conn.commit()
        except Exception:
            logger.debug("Unable to update stream status", exc_info=True)
            conn.rollback()
        finally:
            conn.close()

    def _persist_postgres(
        self,
        data: dict[str, Any],
        ts: datetime,
        kafka_topic: str | None,
        kafka_partition: int | None,
        kafka_offset: int | None,
    ) -> bool:
        """Persist DB-owned state once per event_id."""
        event_id = data["event_id"]
        event_type = data["event_type"]
        user_id = data["user_id"]
        geo = event_geo(data)
        attrs = event_attributes(data)
        amount = float(data.get("amount") or 0.0)
        product_id = data.get("product_id")
        order_id = data.get("order_id")
        txn_id = data.get("transaction_id")
        is_order = 1 if event_type in ORDER_EVENT_TYPES else 0
        failed_payment = 1 if event_type == "payment_failed" else 0
        win_start, win_end = minute_window(ts)
        window_id = metric_id(win_start)

        conn = _pg_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO processed_events
                    (event_id, event_type, user_id, event_timestamp, product_id, order_id,
                     transaction_id, amount, country, region, city, kafka_topic,
                     kafka_partition, kafka_offset, postgres_persisted, updated_at)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, FALSE, NOW())
                    ON CONFLICT (event_id) DO NOTHING
                    """,
                    (
                        event_id,
                        event_type,
                        user_id,
                        ts,
                        product_id,
                        order_id,
                        txn_id,
                        data.get("amount"),
                        geo.get("country"),
                        geo.get("region"),
                        geo.get("city"),
                        kafka_topic,
                        kafka_partition,
                        kafka_offset,
                    ),
                )
                cur.execute(
                    """
                    SELECT postgres_persisted
                    FROM processed_events
                    WHERE event_id = %s
                    FOR UPDATE
                    """,
                    (event_id,),
                )
                row = cur.fetchone()
                if row and row[0]:
                    conn.commit()
                    return False

                if user_id:
                    spent = revenue_amount(data)
                    reg_at = ts if event_type == "user_registered" else None
                    cur.execute(
                        """
                        INSERT INTO users (user_id, registered_at, last_seen, order_count, total_spent)
                        VALUES (%s, %s, %s, %s, %s)
                        ON CONFLICT (user_id) DO UPDATE SET
                            registered_at = COALESCE(users.registered_at, EXCLUDED.registered_at),
                            last_seen = GREATEST(COALESCE(users.last_seen, EXCLUDED.last_seen), EXCLUDED.last_seen),
                            order_count = users.order_count + EXCLUDED.order_count,
                            total_spent = users.total_spent + EXCLUDED.total_spent
                        """,
                        (user_id, reg_at, ts, is_order, spent),
                    )

                if product_id:
                    is_view = 1 if event_type == "product_viewed" else 0
                    prod_rev = revenue_amount(data)
                    product_name = attrs.get("product_name") or f"Product {product_id}"
                    product_category = attrs.get("product_category") or attrs.get("category") or "general"
                    product_price = float(attrs.get("product_price") or data.get("amount") or 0.0)
                    cur.execute(
                        """
                        INSERT INTO products (product_id, name, category, price, view_count, order_count, revenue)
                        VALUES (%s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (product_id) DO UPDATE SET
                            name = COALESCE(NULLIF(EXCLUDED.name, ''), products.name),
                            category = COALESCE(NULLIF(EXCLUDED.category, ''), products.category),
                            price = CASE WHEN EXCLUDED.price > 0 THEN EXCLUDED.price ELSE products.price END,
                            view_count = products.view_count + EXCLUDED.view_count,
                            order_count = products.order_count + EXCLUDED.order_count,
                            revenue = products.revenue + EXCLUDED.revenue
                        """,
                        (product_id, product_name, product_category, product_price, is_view, is_order, prod_rev),
                    )

                if order_id and user_id and event_type in ORDER_EVENT_TYPES:
                    cur.execute(
                        """
                        INSERT INTO orders (order_id, user_id, total_amount, status, created_at)
                        VALUES (%s, %s, %s, 'completed', %s)
                        ON CONFLICT (order_id) DO NOTHING
                        """,
                        (order_id, user_id, amount, ts),
                    )

                if txn_id and user_id and event_type in PAYMENT_EVENT_TYPES:
                    status = (
                        "success"
                        if event_type == "payment_completed"
                        else ("failed" if event_type == "payment_failed" else "attempted")
                    )
                    cur.execute(
                        """
                        INSERT INTO payments (transaction_id, order_id, user_id, amount, status, payment_method, created_at)
                        VALUES (%s, %s, %s, %s, %s, %s, %s)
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
                        """,
                        (txn_id, order_id, user_id, amount, status, data.get("payment_method"), ts),
                    )

                alert = self.fraud_engine.score_event(
                    data,
                    deterministic_alert_id(event_id),
                    ts.timestamp(),
                )
                if alert:
                    cur.execute(
                        """
                        INSERT INTO fraud_alerts
                        (alert_id, event_id, user_id, transaction_id, risk_score, risk_level,
                         reasons, event_type, amount, timestamp, fraud_scenario)
                        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                        ON CONFLICT (alert_id) DO UPDATE SET
                            risk_score = EXCLUDED.risk_score,
                            risk_level = EXCLUDED.risk_level,
                            reasons = EXCLUDED.reasons,
                            fraud_scenario = EXCLUDED.fraud_scenario
                        """,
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
                        ),
                    )

                cur.execute(
                    """
                    INSERT INTO streaming_metrics
                    (id, window_start, window_end, events_count, orders_count,
                     revenue_total, failed_payments, active_users)
                    VALUES (%s, %s, %s, 0, 0, 0.0, 0, 0)
                    ON CONFLICT (id) DO NOTHING
                    """,
                    (window_id, win_start, win_end),
                )
                cur.execute(
                    """
                    INSERT INTO metric_active_users (window_id, user_id)
                    VALUES (%s, %s)
                    ON CONFLICT (window_id, user_id) DO NOTHING
                    RETURNING user_id
                    """,
                    (window_id, user_id),
                )
                active_user_delta = 1 if cur.fetchone() else 0
                cur.execute(
                    """
                    UPDATE streaming_metrics
                    SET events_count = events_count + 1,
                        orders_count = orders_count + %s,
                        revenue_total = revenue_total + %s,
                        failed_payments = failed_payments + %s,
                        active_users = active_users + %s
                    WHERE id = %s
                    """,
                    (is_order, revenue_amount(data), failed_payment, active_user_delta, window_id),
                )
                cur.execute(
                    """
                    UPDATE processed_events
                    SET postgres_persisted = TRUE,
                        last_error = NULL,
                        updated_at = NOW()
                    WHERE event_id = %s
                    """,
                    (event_id,),
                )
            conn.commit()
            return True
        except (DataError, IntegrityError) as exc:
            conn.rollback()
            raise PermanentProcessingError(f"Permanent database persistence error: {exc}") from exc
        except (OperationalError, InterfaceError, DatabaseError) as exc:
            conn.rollback()
            raise RetryableProcessingError(f"Database persistence error: {exc}") from exc
        finally:
            conn.close()

    def _index_es(self, event: dict[str, Any], event_time: datetime):
        try:
            self._ensure_es_index()
            doc = flatten_event(event, event_time)
            self.es.index(index=ES_INDEX, id=event["event_id"], document=doc)
        except ElasticsearchException as exc:
            raise RetryableProcessingError(f"Elasticsearch indexing failed: {exc}") from exc

    def _write_parquet_event(self, event: dict[str, Any], event_time: datetime):
        try:
            import pyarrow as pa
            import pyarrow.parquet as pq
        except ImportError as exc:
            raise RetryableProcessingError("pyarrow is required for Parquet writes") from exc

        flat = flatten_event(event, event_time)
        partition_path = (
            Path(DATA_LAKE_BASE)
            / "raw"
            / f"year={flat['year']}"
            / f"month={flat['month']}"
            / f"day={flat['day']}"
            / f"hour={flat['hour']}"
        )
        try:
            partition_path.mkdir(parents=True, exist_ok=True)
            out_file = partition_path / f"event_{safe_event_file_stem(event['event_id'])}.parquet"
            table = pa.Table.from_pylist([flat])
            pq.write_table(table, out_file)
        except Exception as exc:
            raise RetryableProcessingError(f"Parquet write failed: {exc}") from exc

    def process_event(
        self,
        raw: str | dict[str, Any],
        kafka_topic: str | None = None,
        kafka_partition: int | None = None,
        kafka_offset: int | None = None,
    ):
        result = parse_event(raw)
        if not result.is_valid:
            self.errors += 1
            self._send_to_dlq(raw, "invalid_event", result.errors)
            self._update_stream_status()
            return

        event = result.event
        assert event is not None
        data = event.model_dump()
        event_id = data["event_id"]
        ts = parse_event_datetime(data["timestamp"])
        if not is_event_time_acceptable(
            ts,
            max_lag=timedelta(hours=MAX_EVENT_LAG_HOURS),
            max_future_skew=timedelta(seconds=MAX_EVENT_FUTURE_SKEW_SECONDS),
        ):
            self.errors += 1
            self._send_to_dlq(
                raw,
                "event_time_out_of_range",
                [f"timestamp {data['timestamp']} is outside the accepted streaming window"],
            )
            self._update_stream_status()
            return

        state = self._get_event_state(event_id)
        if state and all(state.values()):
            logger.info("Skipping already processed event_id=%s", event_id)
            return
        first_completion = not (state and all(state.values()))

        if not state or not state["postgres_persisted"]:
            self._persist_postgres(data, ts, kafka_topic, kafka_partition, kafka_offset)
            state = self._get_event_state(event_id)

        if not state or not state["elasticsearch_indexed"]:
            try:
                self._index_es(data, ts)
                self._mark_sink_complete(event_id, "elasticsearch_indexed")
            except RetryableProcessingError as exc:
                self._record_event_error(event_id, str(exc))
                raise

        state = self._get_event_state(event_id)
        if not state or not state["parquet_written"]:
            try:
                self._write_parquet_event(data, ts)
                self._mark_sink_complete(event_id, "parquet_written")
            except RetryableProcessingError as exc:
                self._record_event_error(event_id, str(exc))
                raise

        if first_completion:
            self.events_processed += 1
            self._update_stream_status(ts)
        if self.events_processed and self.events_processed % 500 == 0:
            logger.info("Processed %d unique events", self.events_processed)

    def _commit_message(self, consumer: KafkaConsumer, message):
        tp = TopicPartition(message.topic, message.partition)
        consumer.commit({tp: OffsetAndMetadata(message.offset + 1, None)})

    def run(self):
        consumer = KafkaConsumer(
            KAFKA_TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP.split(","),
            group_id=KAFKA_GROUP,
            auto_offset_reset="earliest",
            enable_auto_commit=False,
            api_version=(2, 8, 0),
            value_deserializer=lambda m: m.decode("utf-8"),
        )
        logger.info("Processor started, consuming from %s", KAFKA_TOPIC)
        try:
            for message in consumer:
                attempts = 0
                while True:
                    try:
                        self.process_event(
                            message.value,
                            kafka_topic=message.topic,
                            kafka_partition=message.partition,
                            kafka_offset=message.offset,
                        )
                        self._commit_message(consumer, message)
                        break
                    except PermanentProcessingError as exc:
                        self.errors += 1
                        logger.error("Permanent persistence error at offset %s: %s", message.offset, exc)
                        try:
                            self._send_to_dlq(
                                message.value,
                                "permanent_persistence_error",
                                [str(exc)],
                            )
                            self._update_stream_status()
                            self._commit_message(consumer, message)
                            break
                        except RetryableProcessingError as dlq_exc:
                            logger.error("Could not publish permanent failure to DLQ: %s", dlq_exc)
                            time.sleep(PROCESSING_RETRY_DELAY_SECONDS)
                    except RetryableProcessingError as exc:
                        attempts += 1
                        self.errors += 1
                        logger.error(
                            "Retryable processing error at offset %s (attempt %d): %s",
                            message.offset,
                            attempts,
                            exc,
                        )
                        self._update_stream_status()
                        if attempts >= PROCESSING_MAX_FAST_RETRIES:
                            tp = TopicPartition(message.topic, message.partition)
                            consumer.seek(tp, message.offset)
                            attempts = 0
                            logger.warning(
                                "Leaving Kafka offset %s uncommitted and retrying after %.1fs",
                                message.offset,
                                PROCESSING_RETRY_DELAY_SECONDS,
                            )
                        time.sleep(PROCESSING_RETRY_DELAY_SECONDS)
                    except Exception:
                        attempts += 1
                        self.errors += 1
                        logger.exception("Unexpected processor error at offset %s", message.offset)
                        self._update_stream_status()
                        if attempts >= PROCESSING_MAX_FAST_RETRIES:
                            tp = TopicPartition(message.topic, message.partition)
                            consumer.seek(tp, message.offset)
                            attempts = 0
                        time.sleep(PROCESSING_RETRY_DELAY_SECONDS)
        except KeyboardInterrupt:
            logger.info("Shutting down")
        finally:
            try:
                self._update_stream_status()
            except Exception:
                logger.debug("Final stream status update failed", exc_info=True)
            if self._dlq_producer is not None:
                self._dlq_producer.flush()
                self._dlq_producer.close()
            consumer.close()


if __name__ == "__main__":
    StreamProcessor().run()
