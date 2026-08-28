"""Synthetic e-commerce event generator for StreamGuard."""

from __future__ import annotations

import argparse
import json
import logging
import random
import sys
import time
import uuid
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Generator, Iterator, Optional

# Allow imports from project root
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from fraud.schemas import EventType, utc_now_iso

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("streamguard.generator")

COUNTRIES = ["US", "UK", "DE", "FR", "CA", "AU", "IN", "JP", "BR", "MX"]
REGIONS = {
    "US": ["CA", "NY", "TX", "FL", "WA"],
    "UK": ["England", "Scotland", "Wales"],
    "DE": ["Bavaria", "Berlin", "Hamburg"],
    "FR": ["Ile-de-France", "Provence"],
    "CA": ["ON", "BC", "QC"],
    "AU": ["NSW", "VIC", "QLD"],
    "IN": ["MH", "KA", "DL"],
    "JP": ["Tokyo", "Osaka"],
    "BR": ["SP", "RJ"],
    "MX": ["CDMX", "Jalisco"],
}
DEVICE_TYPES = ["desktop", "mobile", "tablet"]
OS_LIST = ["Windows", "macOS", "Linux", "iOS", "Android"]
BROWSERS = ["Chrome", "Firefox", "Safari", "Edge"]
PAYMENT_METHODS = ["credit_card", "debit_card", "paypal", "apple_pay", "google_pay"]
CATEGORIES = ["electronics", "clothing", "home", "books", "sports", "beauty"]

FRAUD_SCENARIOS = {
    "high_value_anomaly": "High-value transaction anomaly",
    "transaction_burst": "Transaction burst",
    "multiple_failed_payments": "Multiple failed payments",
    "geographic_anomaly": "Geographic anomaly",
    "device_anomaly": "Device anomaly",
    "repeated_transaction": "Repeated transaction attempt",
}


class EventGenerator:
    """Configurable synthetic e-commerce event generator."""

    def __init__(
        self,
        num_users: int = 1000,
        num_products: int = 500,
        seed: int = 42,
        fraud_rate: float = 0.02,
    ):
        self.rng = random.Random(seed)
        self.num_users = num_users
        self.num_products = num_products
        self.fraud_rate = fraud_rate
        self.users = [f"user_{i:06d}" for i in range(num_users)]
        self.products = [
            {
                "product_id": f"prod_{i:05d}",
                "name": f"Product {i}",
                "category": self.rng.choice(CATEGORIES),
                "price": round(self.rng.uniform(5, 500), 2),
            }
            for i in range(num_products)
        ]
        self._sessions: dict[str, str] = {}
        self._carts: dict[str, list[str]] = {}
        self._orders: dict[str, dict] = {}
        self._user_geo: dict[str, dict] = {}
        self._user_device: dict[str, dict] = {}
        self._event_count = 0
        self._spike_multiplier = 1.0

    def _new_event_id(self) -> str:
        return str(uuid.uuid4())

    def _get_session(self, user_id: str) -> str:
        if user_id not in self._sessions:
            self._sessions[user_id] = f"sess_{uuid.uuid4().hex[:12]}"
        return self._sessions[user_id]

    def _get_geo(self, user_id: str) -> dict:
        if user_id not in self._user_geo:
            country = self.rng.choice(COUNTRIES)
            self._user_geo[user_id] = {
                "country": country,
                "region": self.rng.choice(REGIONS.get(country, ["unknown"])),
                "city": f"City_{self.rng.randint(1, 100)}",
                "ip_hash": uuid.uuid4().hex[:16],
            }
        return self._user_geo[user_id]

    def _get_device(self, user_id: str) -> dict:
        if user_id not in self._user_device:
            self._user_device[user_id] = {
                "device_type": self.rng.choice(DEVICE_TYPES),
                "os": self.rng.choice(OS_LIST),
                "browser": self.rng.choice(BROWSERS),
            }
        return self._user_device[user_id]

    def _base_event(self, user_id: str, event_type: str, **kwargs) -> dict[str, Any]:
        event = {
            "event_id": self._new_event_id(),
            "event_type": event_type,
            "timestamp": utc_now_iso(),
            "user_id": user_id,
            "session_id": self._get_session(user_id),
            "currency": "USD",
            "device": self._get_device(user_id),
            "geo": self._get_geo(user_id),
            "attributes": {},
            "is_suspicious": False,
            "fraud_scenario": None,
        }
        event.update(kwargs)
        return event

    def _pick_user(self) -> str:
        return self.rng.choice(self.users)

    def _pick_product(self) -> dict:
        return self.rng.choice(self.products)

    @staticmethod
    def _product_attributes(product: dict[str, Any], **extra: Any) -> dict[str, Any]:
        attrs = {
            "product_name": product["name"],
            "product_category": product["category"],
            "product_price": str(product["price"]),
        }
        attrs.update(extra)
        return attrs

    def generate_normal_event(self) -> dict[str, Any]:
        """Generate a normal e-commerce event following realistic funnel."""
        user_id = self._pick_user()
        roll = self.rng.random()

        if roll < 0.15:
            product = self._pick_product()
            return self._base_event(
                user_id,
                EventType.PRODUCT_VIEWED.value,
                product_id=product["product_id"],
                attributes=self._product_attributes(product, page="product_detail"),
            )
        if roll < 0.25:
            return self._base_event(
                user_id,
                EventType.PRODUCT_SEARCHED.value,
                attributes={"query": self.rng.choice(["laptop", "shoes", "phone", "book"])},
            )
        if roll < 0.35:
            product = self._pick_product()
            self._carts.setdefault(user_id, []).append(product["product_id"])
            return self._base_event(
                user_id,
                EventType.CART_ADDED.value,
                product_id=product["product_id"],
                amount=product["price"],
                attributes=self._product_attributes(product),
            )
        if roll < 0.50:
            return self._generate_purchase_flow(user_id, suspicious=False)
        if roll < 0.55:
            return self._base_event(user_id, EventType.USER_REGISTERED.value)
        if roll < 0.60:
            return self._base_event(
                user_id,
                EventType.ORDER_CANCELLED.value,
                order_id=f"ord_{uuid.uuid4().hex[:10]}",
            )
        if roll < 0.65:
            return self._base_event(
                user_id,
                EventType.REFUND_REQUESTED.value,
                order_id=f"ord_{uuid.uuid4().hex[:10]}",
                amount=round(self.rng.uniform(10, 200), 2),
            )
        product = self._pick_product()
        return self._base_event(
            user_id,
            EventType.PRODUCT_VIEWED.value,
            product_id=product["product_id"],
            attributes=self._product_attributes(product),
        )

    def _generate_purchase_flow(
        self, user_id: str, suspicious: bool = False, scenario: Optional[str] = None
    ) -> dict[str, Any]:
        product = self._pick_product()
        order_id = f"ord_{uuid.uuid4().hex[:10]}"
        txn_id = f"txn_{uuid.uuid4().hex[:12]}"
        amount = product["price"]

        if suspicious and scenario == "high_value_anomaly":
            amount = round(self.rng.uniform(8000, 15000), 2)
        elif suspicious and scenario == "transaction_burst":
            amount = round(self.rng.uniform(50, 200), 2)

        events_roll = self.rng.random()
        if events_roll < 0.05 and not suspicious:
            return self._base_event(
                user_id,
                EventType.PAYMENT_FAILED.value,
                product_id=product["product_id"],
                order_id=order_id,
                transaction_id=txn_id,
                amount=amount,
                payment_method=self.rng.choice(PAYMENT_METHODS),
                attributes=self._product_attributes(product),
                is_suspicious=suspicious,
                fraud_scenario=scenario,
            )

        event_type = EventType.PAYMENT_COMPLETED.value
        if self.rng.random() < 0.3:
            event_type = EventType.ORDER_PLACED.value

        return self._base_event(
            user_id,
            event_type,
            product_id=product["product_id"],
            order_id=order_id,
            transaction_id=txn_id,
            amount=amount,
            payment_method=self.rng.choice(PAYMENT_METHODS),
            attributes=self._product_attributes(product),
            is_suspicious=suspicious,
            fraud_scenario=scenario,
        )

    def generate_fraud_event(self, scenario: str) -> dict[str, Any]:
        """Generate a deliberately suspicious event for a given scenario."""
        if not hasattr(self, "_scenario_users"):
            self._scenario_users: dict[str, str] = {}
            self._scenario_counts: dict[str, int] = defaultdict(int)

        if scenario not in self._scenario_users or self._scenario_counts[scenario] >= 10:
            self._scenario_users[scenario] = self._pick_user()
            self._scenario_counts[scenario] = 0

        user_id = self._scenario_users[scenario]
        self._scenario_counts[scenario] += 1

        if scenario == "high_value_anomaly":
            return self._generate_purchase_flow(
                user_id, suspicious=True, scenario=scenario
            )

        if scenario == "transaction_burst":
            return self._generate_purchase_flow(
                user_id, suspicious=True, scenario=scenario
            )

        if scenario == "multiple_failed_payments":
            product = self._pick_product()
            return self._base_event(
                user_id,
                EventType.PAYMENT_FAILED.value,
                product_id=product["product_id"],
                order_id=f"ord_{uuid.uuid4().hex[:10]}",
                transaction_id=f"txn_{uuid.uuid4().hex[:12]}",
                amount=product["price"],
                payment_method=self.rng.choice(PAYMENT_METHODS),
                is_suspicious=True,
                fraud_scenario=scenario,
            )

        if scenario == "geographic_anomaly":
            geo = self._get_geo(user_id).copy()
            geo["country"] = self.rng.choice([c for c in COUNTRIES if c != geo["country"]])
            geo["region"] = "ANOMALY"
            event = self._generate_purchase_flow(user_id, suspicious=True, scenario=scenario)
            event["geo"] = geo
            return event

        if scenario == "device_anomaly":
            device = {"device_type": "unknown_bot", "os": "Automated", "browser": "Bot/1.0"}
            event = self._generate_purchase_flow(user_id, suspicious=True, scenario=scenario)
            event["device"] = device
            return event

        if scenario == "repeated_transaction":
            if not hasattr(self, "_repeat_txn_id"):
                self._repeat_txn_id: dict[str, str] = {}
            if scenario not in self._repeat_txn_id or self._scenario_counts[scenario] == 1:
                self._repeat_txn_id[scenario] = f"txn_repeat_{user_id[-4:]}_{uuid.uuid4().hex[:6]}"
            txn_id = self._repeat_txn_id[scenario]
            event = self._generate_purchase_flow(user_id, suspicious=True, scenario=scenario)
            event["transaction_id"] = txn_id
            event["event_type"] = EventType.PAYMENT_ATTEMPTED.value
            return event

        return self._generate_purchase_flow(user_id, suspicious=True, scenario=scenario)

    def generate_event(self) -> dict[str, Any]:
        """Generate one event, occasionally injecting fraud scenarios."""
        self._event_count += 1

        # Traffic spike simulation every ~500 events
        if self._event_count % 500 == 0:
            self._spike_multiplier = 3.0
        elif self._event_count % 500 == 50:
            self._spike_multiplier = 1.0

        if self.rng.random() < self.fraud_rate:
            scenario = self.rng.choice(list(FRAUD_SCENARIOS.keys()))
            return self.generate_fraud_event(scenario)

        return self.generate_normal_event()

    def event_stream(self, count: Optional[int] = None) -> Iterator[dict[str, Any]]:
        """Stream events without loading all into memory."""
        i = 0
        while count is None or i < count:
            yield self.generate_event()
            i += 1


def create_kafka_producer(bootstrap_servers: str):
    try:
        from kafka import KafkaProducer
    except ImportError:
        from kafka import KafkaProducer  # type: ignore

    return KafkaProducer(
        bootstrap_servers=bootstrap_servers.split(","),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        acks="all",
        retries=5,
        retry_backoff_ms=500,
        api_version=(2, 8, 0),
    )


def run_generator(args: argparse.Namespace) -> None:
    gen = EventGenerator(
        num_users=args.users,
        num_products=args.products,
        seed=args.seed,
        fraud_rate=args.fraud_rate,
    )

    producer = None
    if not args.stdout:
        producer = create_kafka_producer(args.kafka_servers)
        logger.info("Connected to Kafka at %s", args.kafka_servers)

    def _stream():
        if args.scenario:
            logger.info("Generating fraud scenario: %s", args.scenario)
            for _ in range(args.events):
                yield gen.generate_fraud_event(args.scenario)
        else:
            yield from gen.event_stream(args.events)

    sent = 0
    start = time.time()
    interval = 1.0 / args.rate if args.rate > 0 else 0

    try:
        for event in _stream():
            if args.stdout:
                print(json.dumps(event))
            elif producer:
                future = producer.send(
                    args.topic,
                    key=event["user_id"],
                    value=event,
                )
                try:
                    future.get(timeout=10)
                except Exception as e:
                    logger.error("Failed to send event %s: %s", event["event_id"], e)
                    time.sleep(1)
                    future = producer.send(args.topic, key=event["user_id"], value=event)
                    future.get(timeout=10)

            sent += 1
            if sent % 1000 == 0:
                elapsed = time.time() - start
                logger.info("Sent %d events (%.1f events/sec)", sent, sent / max(elapsed, 0.001))

            if interval > 0:
                time.sleep(interval)
    finally:
        if producer:
            producer.flush()
            producer.close()

    elapsed = time.time() - start
    logger.info(
        "Completed: %d events in %.2fs (%.1f events/sec)",
        sent,
        elapsed,
        sent / max(elapsed, 0.001),
    )


def main():
    parser = argparse.ArgumentParser(description="StreamGuard synthetic event generator")
    parser.add_argument("--events", type=int, default=1000, help="Number of events to generate")
    parser.add_argument("--rate", type=float, default=100, help="Events per second (0 = max speed)")
    parser.add_argument("--users", type=int, default=1000, help="Number of synthetic users")
    parser.add_argument("--products", type=int, default=500, help="Number of synthetic products")
    parser.add_argument("--seed", type=int, default=42, help="Random seed for reproducibility")
    parser.add_argument("--fraud-rate", type=float, default=0.02, help="Fraud injection rate")
    parser.add_argument(
        "--kafka-servers",
        default="127.0.0.1:41922",
        help="Kafka bootstrap servers",
    )
    parser.add_argument("--topic", default="ecommerce.events", help="Kafka topic")
    parser.add_argument("--stdout", action="store_true", help="Print to stdout instead of Kafka")
    parser.add_argument(
        "--scenario",
        choices=list(FRAUD_SCENARIOS.keys()),
        help="Generate specific fraud scenario events",
    )
    args = parser.parse_args()
    run_generator(args)


if __name__ == "__main__":
    main()
