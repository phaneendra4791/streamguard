"""End-to-end pipeline integration test (requires Docker services)."""

import json
import os
import subprocess
import sys
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent.parent
KAFKA = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:41922")


def _kafka_available() -> bool:
    try:
        from kafka import KafkaAdminClient
        admin = KafkaAdminClient(bootstrap_servers=KAFKA.split(","), api_version=(2, 8, 0), request_timeout_ms=3000)
        admin.close()
        return True
    except Exception:
        return False


@pytest.mark.integration
@pytest.mark.skipif(not _kafka_available(), reason="Kafka not available")
def test_generator_produces_to_kafka():
    """Generate events and verify they appear in Kafka topic."""
    from kafka import KafkaConsumer

    consumer = KafkaConsumer(
        "ecommerce.events",
        bootstrap_servers=KAFKA.split(","),
        auto_offset_reset="latest",
        consumer_timeout_ms=5000,
        api_version=(2, 8, 0),
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )

    proc = subprocess.run(
        [sys.executable, str(ROOT / "generator" / "generate_events.py"),
         "--events", "10", "--rate", "0", "--kafka-servers", KAFKA],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert proc.returncode == 0, proc.stderr

    count = sum(1 for _ in consumer)
    consumer.close()
    assert count > 0, "No events were consumed from Kafka topic"


@pytest.mark.integration
@pytest.mark.skipif(not _kafka_available(), reason="Kafka not available")
def test_fraud_scenario_generation():
    """Verify fraud scenario events are valid and flagged."""
    sys.path.insert(0, str(ROOT))
    from fraud.schemas import parse_event

    proc = subprocess.run(
        [sys.executable, str(ROOT / "generator" / "generate_events.py"),
         "--scenario", "high_value_anomaly", "--events", "3", "--stdout"],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert proc.returncode == 0
    lines = [l for l in proc.stdout.strip().split("\n") if l.startswith("{")]
    assert len(lines) == 3
    for line in lines:
        event = json.loads(line)
        result = parse_event(event)
        assert result.is_valid
        assert event.get("is_suspicious") is True
        assert event.get("fraud_scenario") == "high_value_anomaly"
