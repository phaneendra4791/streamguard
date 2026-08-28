"""Shared event helpers for StreamGuard processors."""

from __future__ import annotations

import hashlib
import re
from datetime import datetime, timedelta, timezone
from typing import Any


ORDER_EVENT_TYPES = {"order_placed", "payment_completed"}
PAYMENT_EVENT_TYPES = {"payment_completed", "payment_failed", "payment_attempted"}


def parse_event_datetime(value: str) -> datetime:
    """Parse an ISO timestamp and normalize it to UTC."""
    ts = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


def is_event_time_acceptable(
    event_time: datetime,
    now: datetime | None = None,
    max_lag: timedelta = timedelta(hours=24),
    max_future_skew: timedelta = timedelta(minutes=5),
) -> bool:
    """Reject obviously stale or future-dated events before they corrupt metrics.

    StreamGuard's local dashboard treats analytics as a current operational view.
    Events are aggregated by event time, but events older than the configured lag
    are sent to the DLQ instead of being folded into a misleading current run.
    """
    reference = now or datetime.now(timezone.utc)
    event_time = event_time.astimezone(timezone.utc)
    return reference - max_lag <= event_time <= reference + max_future_skew


def minute_window(event_time: datetime) -> tuple[datetime, datetime]:
    start = event_time.astimezone(timezone.utc).replace(second=0, microsecond=0)
    return start, start + timedelta(minutes=1)


def metric_id(window_start: datetime) -> str:
    return f"metric_{window_start.astimezone(timezone.utc):%Y%m%d%H%M}"


def deterministic_alert_id(event_id: str) -> str:
    return hashlib.md5(event_id.encode("utf-8")).hexdigest()


def safe_event_file_stem(event_id: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9_.-]+", "_", event_id).strip("._")
    if not cleaned:
        cleaned = hashlib.md5(event_id.encode("utf-8")).hexdigest()
    return cleaned[:80]


def event_geo(event: dict[str, Any]) -> dict[str, Any]:
    geo = event.get("geo") or {}
    return geo if isinstance(geo, dict) else {}


def event_device(event: dict[str, Any]) -> dict[str, Any]:
    device = event.get("device") or {}
    return device if isinstance(device, dict) else {}


def event_attributes(event: dict[str, Any]) -> dict[str, Any]:
    attrs = event.get("attributes") or {}
    return attrs if isinstance(attrs, dict) else {}


def revenue_amount(event: dict[str, Any]) -> float:
    if event.get("event_type") in ORDER_EVENT_TYPES:
        return float(event.get("amount") or 0.0)
    return 0.0


def flatten_event(event: dict[str, Any], event_time: datetime | None = None) -> dict[str, Any]:
    ts = event_time or parse_event_datetime(event["timestamp"])
    geo = event_geo(event)
    device = event_device(event)
    attrs = event_attributes(event)
    return {
        "event_id": event.get("event_id"),
        "event_type": event.get("event_type"),
        "timestamp": event.get("timestamp"),
        "event_time": ts.isoformat(),
        "user_id": event.get("user_id"),
        "session_id": event.get("session_id"),
        "product_id": event.get("product_id"),
        "order_id": event.get("order_id"),
        "transaction_id": event.get("transaction_id"),
        "amount": event.get("amount"),
        "currency": event.get("currency"),
        "payment_method": event.get("payment_method"),
        "country": geo.get("country"),
        "region": geo.get("region"),
        "city": geo.get("city"),
        "device_type": device.get("device_type"),
        "device_os": device.get("os"),
        "browser": device.get("browser"),
        "product_name": attrs.get("product_name"),
        "product_category": attrs.get("product_category"),
        "is_suspicious": bool(event.get("is_suspicious", False)),
        "fraud_scenario": event.get("fraud_scenario"),
        "year": ts.year,
        "month": ts.month,
        "day": ts.day,
        "hour": ts.hour,
    }
