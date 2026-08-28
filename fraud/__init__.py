"""Fraud detection package for StreamGuard."""

from fraud.engine import FraudAlert, FraudConfig, FraudEngine, RiskLevel, classify_risk
from fraud.schemas import (
    EcommerceEvent,
    EventType,
    SUPPORTED_EVENT_TYPES,
    ValidationResult,
    parse_event,
)

__all__ = [
    "FraudAlert",
    "FraudConfig",
    "FraudEngine",
    "RiskLevel",
    "classify_risk",
    "EcommerceEvent",
    "EventType",
    "SUPPORTED_EVENT_TYPES",
    "ValidationResult",
    "parse_event",
]
