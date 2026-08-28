import pytest

from fraud.engine import FraudEngine, classify_risk
from fraud.schemas import parse_event


class TestEventValidation:
    def test_valid_event(self, sample_event):
        result = parse_event(sample_event)
        assert result.is_valid
        assert result.event.event_type == "payment_completed"

    def test_missing_required_field(self, sample_event):
        del sample_event["event_id"]
        result = parse_event(sample_event)
        assert not result.is_valid
        assert any("event_id" in e for e in result.errors)

    def test_invalid_event_type(self, sample_event):
        sample_event["event_type"] = "invalid_type"
        result = parse_event(sample_event)
        assert not result.is_valid

    def test_negative_amount(self, sample_event):
        sample_event["amount"] = -10.0
        result = parse_event(sample_event)
        assert not result.is_valid

    def test_invalid_timestamp(self, sample_event):
        sample_event["timestamp"] = "not-a-date"
        result = parse_event(sample_event)
        assert not result.is_valid

    def test_invalid_json(self):
        result = parse_event("{bad json")
        assert not result.is_valid


class TestFraudEngine:
    def test_low_risk_normal_event(self, sample_event):
        engine = FraudEngine()
        alert = engine.score_event(sample_event, "alert-1", 1000000.0)
        assert alert is None

    def test_high_amount_triggers_alert(self, sample_event):
        sample_event["amount"] = 10000.0
        engine = FraudEngine()
        alert = engine.score_event(sample_event, "alert-2", 1000000.0)
        assert alert is not None
        assert alert.risk_score >= 35
        assert any("amount" in r.lower() for r in alert.reasons)

    def test_suspicious_scenario(self, sample_event):
        sample_event["is_suspicious"] = True
        sample_event["fraud_scenario"] = "high_value_anomaly"
        engine = FraudEngine()
        alert = engine.score_event(sample_event, "alert-3", 1000000.0)
        assert alert is not None
        assert alert.fraud_scenario == "high_value_anomaly"

    def test_transaction_burst(self, sample_event):
        engine = FraudEngine()
        ts = 1000000.0
        alerts = []
        for i in range(6):
            evt = {**sample_event, "event_id": f"evt-{i}"}
            alert = engine.score_event(evt, f"alert-{i}", ts + i)
            if alert:
                alerts.append(alert)
        assert len(alerts) >= 1
        assert any("window" in r.lower() or "transactions" in r.lower() for a in alerts for r in a.reasons)

    def test_geographic_anomaly(self, sample_event):
        engine = FraudEngine()
        engine.score_event(sample_event, "a1", 1000.0)
        sample_event["geo"] = {"country": "RU", "region": "Moscow", "city": "Moscow", "ip_hash": "x"}
        alert = engine.score_event(sample_event, "a2", 1001.0)
        assert alert is not None
        assert any("geographic" in r.lower() for r in alert.reasons)

    def test_classify_risk_levels(self):
        assert classify_risk(10).value == "LOW"
        assert classify_risk(40).value == "MEDIUM"
        assert classify_risk(65).value == "HIGH"
        assert classify_risk(90).value == "CRITICAL"
