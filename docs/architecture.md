# StreamGuard Architecture

## Overview

StreamGuard implements a lambda-style architecture combining real-time streaming and batch-capable storage:

```
Synthetic Event Generator (Python)
        │
        ▼
Apache Kafka (ecommerce.events, ecommerce.events.dlq)
        │
        ▼
Spark Structured Streaming  ──or──  Local Kafka Processor (dev)
        │
        ├── Data Validation / Cleaning
        ├── Feature Generation
        │
        ├──────────────┬────────────────┬──────────────────┐
        ▼              ▼                ▼                  ▼
   PostgreSQL     Fraud Alerts     Parquet Data Lake    Elasticsearch
   (metrics)      (rule-based)     (raw/processed)      (event search)
        │              │
        └──────┬───────┘
               ▼
          FastAPI Backend
               │
               ▼
         React Dashboard
```

## Storage Responsibilities

| Store | Purpose |
|-------|---------|
| **PostgreSQL** | Transactional aggregates, fraud alerts, streaming metrics, stream status |
| **Parquet (data lake)** | Immutable event history, partitioned by year/month/day/hour |
| **Elasticsearch** | Full-text and filtered search over indexed events |
| **Kafka** | Durable event streaming buffer |

## Kafka Topics

| Topic | Partitions | Replication | Purpose |
|-------|------------|-------------|---------|
| `ecommerce.events` | 6 | 1 | Primary e-commerce event stream (JSON) |
| `ecommerce.events.dlq` | 3 | 1 | Dead-letter queue for invalid events |

**Consumer groups:**
- `streamguard-processor` — Python local processor
- Spark Structured Streaming manages its own offsets via checkpoint

## Event Schema

All events are JSON with required fields: `event_id`, `event_type`, `timestamp`, `user_id`, `session_id`.

Supported `event_type` values: `user_registered`, `product_viewed`, `product_searched`, `cart_added`, `checkout_started`, `payment_attempted`, `payment_completed`, `payment_failed`, `order_placed`, `order_cancelled`, `refund_requested`.

## Fraud Detection

Rule-based (not ML) transparent scoring engine with configurable thresholds. Risk levels: LOW (0-34), MEDIUM (35-59), HIGH (60-79), CRITICAL (80-100).

## Ports

| Service | Host Port |
|---------|-----------|
| Frontend | 41731 |
| FastAPI | 41827 |
| PostgreSQL | 41432 |
| Kafka | 41922 |
| Kafka UI | 41580 |
| Elasticsearch | 41601 |
