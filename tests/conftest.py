import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))


@pytest.fixture
def sample_event():
    return {
        "event_id": "evt-001",
        "event_type": "payment_completed",
        "timestamp": "2026-08-27T10:00:00+00:00",
        "user_id": "user_000001",
        "session_id": "sess_abc123",
        "product_id": "prod_00001",
        "order_id": "ord_abc",
        "transaction_id": "txn_abc",
        "amount": 150.0,
        "currency": "USD",
        "payment_method": "credit_card",
        "device": {"device_type": "desktop", "os": "Windows", "browser": "Chrome"},
        "geo": {"country": "US", "region": "CA", "city": "LA", "ip_hash": "abc123"},
        "attributes": {},
        "is_suspicious": False,
        "fraud_scenario": None,
    }
