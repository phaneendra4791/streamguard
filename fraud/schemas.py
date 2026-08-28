"""Shared event schemas and validation for StreamGuard."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Optional

from pydantic import BaseModel, Field, field_validator


class EventType(str, Enum):
    USER_REGISTERED = "user_registered"
    PRODUCT_VIEWED = "product_viewed"
    PRODUCT_SEARCHED = "product_searched"
    CART_ADDED = "cart_added"
    CHECKOUT_STARTED = "checkout_started"
    PAYMENT_ATTEMPTED = "payment_attempted"
    PAYMENT_COMPLETED = "payment_completed"
    PAYMENT_FAILED = "payment_failed"
    ORDER_PLACED = "order_placed"
    ORDER_CANCELLED = "order_cancelled"
    REFUND_REQUESTED = "refund_requested"


SUPPORTED_EVENT_TYPES = {e.value for e in EventType}


class DeviceInfo(BaseModel):
    device_type: str = "desktop"
    os: str = "unknown"
    browser: str = "unknown"


class GeoInfo(BaseModel):
    country: str = "US"
    region: str = "unknown"
    city: str = "unknown"
    ip_hash: Optional[str] = None


class EcommerceEvent(BaseModel):
    event_id: str
    event_type: str
    timestamp: str
    user_id: str
    session_id: str
    product_id: Optional[str] = None
    order_id: Optional[str] = None
    transaction_id: Optional[str] = None
    amount: Optional[float] = None
    currency: str = "USD"
    payment_method: Optional[str] = None
    device: DeviceInfo = Field(default_factory=DeviceInfo)
    geo: GeoInfo = Field(default_factory=GeoInfo)
    attributes: dict[str, Any] = Field(default_factory=dict)
    is_suspicious: bool = False
    fraud_scenario: Optional[str] = None

    @field_validator("event_type")
    @classmethod
    def validate_event_type(cls, v: str) -> str:
        if v not in SUPPORTED_EVENT_TYPES:
            raise ValueError(f"Unsupported event_type: {v}")
        return v

    @field_validator("amount")
    @classmethod
    def validate_amount(cls, v: Optional[float]) -> Optional[float]:
        if v is not None and v < 0:
            raise ValueError("amount must be non-negative")
        return v

    @field_validator("timestamp")
    @classmethod
    def validate_timestamp(cls, v: str) -> str:
        try:
            datetime.fromisoformat(v.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError(f"Invalid timestamp: {v}") from exc
        return v


class ValidationResult(BaseModel):
    is_valid: bool
    event: Optional[EcommerceEvent] = None
    errors: list[str] = Field(default_factory=list)
    raw_data: Optional[dict[str, Any]] = None


def parse_event(raw: str | dict[str, Any]) -> ValidationResult:
    """Parse and validate a raw event payload."""
    data: dict[str, Any]
    if isinstance(raw, str):
        try:
            data = json.loads(raw)
        except json.JSONDecodeError as e:
            return ValidationResult(is_valid=False, errors=[f"Invalid JSON: {e}"])
    else:
        data = raw

    errors: list[str] = []
    required = ["event_id", "event_type", "timestamp", "user_id", "session_id"]
    for field in required:
        if field not in data or data[field] in (None, ""):
            errors.append(f"Missing required field: {field}")

    if errors:
        return ValidationResult(is_valid=False, errors=errors, raw_data=data)

    try:
        event = EcommerceEvent(**data)
        return ValidationResult(is_valid=True, event=event, raw_data=data)
    except Exception as e:
        return ValidationResult(is_valid=False, errors=[str(e)], raw_data=data)


def event_to_dict(event: EcommerceEvent) -> dict[str, Any]:
    return event.model_dump()


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()
