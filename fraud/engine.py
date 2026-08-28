"""Rule-based fraud detection engine for StreamGuard."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Optional


class RiskLevel(str, Enum):
    LOW = "LOW"
    MEDIUM = "MEDIUM"
    HIGH = "HIGH"
    CRITICAL = "CRITICAL"


@dataclass
class FraudConfig:
    high_amount_threshold: float = 5000.0
    burst_window_seconds: int = 60
    burst_count_threshold: int = 5
    failed_payment_threshold: int = 3
    geo_change_weight: int = 20
    device_change_weight: int = 15
    high_amount_weight: int = 30
    burst_weight: int = 25
    failed_payment_weight: int = 20
    repeated_attempt_weight: int = 25


@dataclass
class UserContext:
    """Rolling context for a user used in fraud scoring."""
    baseline_amount: float = 100.0
    last_country: Optional[str] = None
    last_device: Optional[str] = None
    recent_timestamps: list[float] = field(default_factory=list)
    failed_payments: int = 0
    transaction_ids: set[str] = field(default_factory=set)
    repeated_attempts: dict[str, int] = field(default_factory=dict)


@dataclass
class FraudAlert:
    alert_id: str
    event_id: str
    user_id: str
    transaction_id: Optional[str]
    risk_score: int
    risk_level: RiskLevel
    reasons: list[str]
    event_type: str
    amount: Optional[float]
    timestamp: str
    fraud_scenario: Optional[str] = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "alert_id": self.alert_id,
            "event_id": self.event_id,
            "user_id": self.user_id,
            "transaction_id": self.transaction_id,
            "risk_score": self.risk_score,
            "risk_level": self.risk_level.value,
            "reasons": self.reasons,
            "event_type": self.event_type,
            "amount": self.amount,
            "timestamp": self.timestamp,
            "fraud_scenario": self.fraud_scenario,
        }


def classify_risk(score: int) -> RiskLevel:
    if score >= 80:
        return RiskLevel.CRITICAL
    if score >= 60:
        return RiskLevel.HIGH
    if score >= 35:
        return RiskLevel.MEDIUM
    return RiskLevel.LOW


class FraudEngine:
    """Transparent rule-based fraud scoring engine."""

    def __init__(self, config: Optional[FraudConfig] = None):
        self.config = config or FraudConfig()
        self._user_contexts: dict[str, UserContext] = {}

    def get_context(self, user_id: str) -> UserContext:
        if user_id not in self._user_contexts:
            self._user_contexts[user_id] = UserContext()
        return self._user_contexts[user_id]

    def score_event(
        self,
        event: dict[str, Any],
        alert_id: str,
        event_ts: float,
    ) -> Optional[FraudAlert]:
        """Score an event and return alert if risk is elevated."""
        event_type = event.get("event_type", "")
        payment_events = {
            "payment_attempted",
            "payment_completed",
            "payment_failed",
            "order_placed",
        }
        if event_type not in payment_events and not event.get("is_suspicious"):
            return None

        user_id = event.get("user_id", "")
        ctx = self.get_context(user_id)
        score = 0
        reasons: list[str] = []

        amount = event.get("amount")
        if amount is not None and amount > self.config.high_amount_threshold:
            score += self.config.high_amount_weight
            score = max(score, 35)  # threshold breach always warrants at least MEDIUM
            reasons.append(
                f"Transaction amount (${amount:.2f}) exceeds threshold "
                f"(${self.config.high_amount_threshold:.2f})"
            )
        elif amount is not None and ctx.baseline_amount > 0:
            ratio = amount / ctx.baseline_amount
            if ratio > 5:
                score += self.config.high_amount_weight
                reasons.append(
                    f"Transaction amount (${amount:.2f}) is significantly above "
                    f"user baseline (${ctx.baseline_amount:.2f})"
                )

        ctx.recent_timestamps = [
            t for t in ctx.recent_timestamps if event_ts - t <= self.config.burst_window_seconds
        ]
        ctx.recent_timestamps.append(event_ts)
        if len(ctx.recent_timestamps) >= self.config.burst_count_threshold:
            score += self.config.burst_weight
            reasons.append(
                f"Multiple transactions detected within "
                f"{self.config.burst_window_seconds}s window "
                f"({len(ctx.recent_timestamps)} events)"
            )

        if event_type == "payment_failed":
            ctx.failed_payments += 1
            if ctx.failed_payments >= self.config.failed_payment_threshold:
                score += self.config.failed_payment_weight
                reasons.append(
                    f"Multiple failed payments ({ctx.failed_payments}) for user"
                )

        geo = event.get("geo") or {}
        country = geo.get("country") if isinstance(geo, dict) else None
        if ctx.last_country and country and ctx.last_country != country:
            score += self.config.geo_change_weight
            reasons.append(
                f"Geographic anomaly: changed from {ctx.last_country} to {country}"
            )
        if country:
            ctx.last_country = country

        device = event.get("device") or {}
        device_type = device.get("device_type") if isinstance(device, dict) else None
        if ctx.last_device and device_type and ctx.last_device != device_type:
            score += self.config.device_change_weight
            reasons.append(f"New device detected: {device_type} (was {ctx.last_device})")
        if device_type:
            ctx.last_device = device_type

        txn_id = event.get("transaction_id")
        if txn_id:
            ctx.repeated_attempts[txn_id] = ctx.repeated_attempts.get(txn_id, 0) + 1
            if ctx.repeated_attempts[txn_id] > 1:
                score += self.config.repeated_attempt_weight
                reasons.append(
                    f"Repeated transaction attempt for {txn_id} "
                    f"({ctx.repeated_attempts[txn_id]} attempts)"
                )

        if event.get("is_suspicious") and event.get("fraud_scenario"):
            score += 20
            reasons.append(f"Known fraud scenario: {event['fraud_scenario']}")

        score = min(score, 100)
        risk_level = classify_risk(score)

        if amount is not None and event_type in ("payment_completed", "order_placed"):
            ctx.baseline_amount = (ctx.baseline_amount * 0.9) + (amount * 0.1)

        if score < 35 and not event.get("is_suspicious"):
            return None

        return FraudAlert(
            alert_id=alert_id,
            event_id=event.get("event_id", ""),
            user_id=user_id,
            transaction_id=txn_id,
            risk_score=score,
            risk_level=risk_level,
            reasons=reasons or ["Suspicious activity detected"],
            event_type=event_type,
            amount=amount,
            timestamp=event.get("timestamp", ""),
            fraud_scenario=event.get("fraud_scenario"),
        )
