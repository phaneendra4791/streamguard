# StreamGuard — Real-Time E-Commerce Intelligence & Fraud Detection Platform

A production-quality portfolio project demonstrating end-to-end big data engineering: Kafka event streaming, Spark Structured Streaming, Parquet data lakes, PostgreSQL analytics, Elasticsearch search, rule-based fraud detection, FastAPI, and a React dashboard.

**No external credentials required.** Runs entirely locally via Docker Compose.

---

## Architecture

```
Event Generator → Kafka → Spark / Python Processor → Validation → Features
                              ↓
         ┌────────────────────┼────────────────────┐
         ↓                    ↓                    ↓
    PostgreSQL           Parquet Lake         Elasticsearch
         ↓                    ↓
              FastAPI ← React Dashboard
```

See [docs/architecture.md](docs/architecture.md) for detailed design.

---

## Services & Ports

| Service | Host port | Runs in Docker? | Notes |
|---------|-----------|-----------------|-------|
| Frontend (React/Vite) | **41731** | Optional (`frontend` service) | Or run locally with `npm run dev` |
| FastAPI backend | **41827** | Optional (`backend` service) | Or run locally with `uvicorn` |
| PostgreSQL | **41432** | Yes | User: `streamguard`, password: `streamguard_dev` |
| Kafka | **41922** | Yes | Bootstrap: `localhost:41922` from host |
| Kafka UI | **41580** | Yes | http://localhost:41580 |
| Elasticsearch | **41601** | Yes | http://localhost:41601 |
| Spark master UI | **8080** | Optional (`spark` profile) | http://localhost:8080 |
| Spark master | **7077** | Optional (`spark` profile) | Internal cluster port |

**Kafka topics** (created by `kafka-init`):
- `ecommerce.events` (6 partitions, RF=1)
- `ecommerce.events.dlq` (3 partitions, RF=1)

---

## Prerequisites

Install these on your **Windows** machine:

| Dependency | Version | Required locally? | Handled by Docker? |
|------------|---------|-------------------|-------------------|
| **Docker Desktop** | Latest, running | Yes | Runs Kafka, Postgres, ES, optional Spark/backend/frontend |
| **Python** | 3.11+ | Yes | Backend Docker image uses 3.11; local dev needs Python |
| **Node.js + npm** | 20+ | Yes (if running frontend locally) | Frontend Docker image uses Node 20 |
| **Java** | Not required locally | No | Only needed inside Spark containers |
| **Spark** | Not required locally | No | Runs inside Docker (`spark` profile) or use Python processor |

No paid services, API keys, or cloud accounts are required.

---

## One-time setup (fresh machine)

Run from the project root (`C:\Users\phane\Desktop\streamguard`):

```powershell
# 1. Environment file
Copy-Item .env.example .env

# 2. Python dependencies
pip install -r backend/requirements.txt
pip install -r generator/requirements.txt
pip install -r streaming/requirements.txt
pip install -r tests/requirements.txt

# 3. Frontend dependencies
cd frontend
npm install
cd ..
```

---

## Option 1 — Docker infrastructure + local application (recommended for development)

Best for development with hot-reload on backend and frontend.

### Terminal 1 — Infrastructure

```powershell
cd C:\Users\phane\Desktop\streamguard

docker compose up -d zookeeper kafka kafka-init kafka-ui postgres elasticsearch
```

Wait ~60 seconds, then verify:

```powershell
docker compose ps
```

All listed services should show `healthy` or `running`. `kafka-init` exits after creating topics (normal).

### Terminal 2 — Database migrations + backend

```powershell
cd C:\Users\phane\Desktop\streamguard\backend

$env:PYTHONPATH = ".."
alembic upgrade head
uvicorn app.main:app --host 0.0.0.0 --port 41827 --reload
```

API: http://localhost:41827/docs

### Terminal 3 — Stream processor (required for data pipeline)

```powershell
cd C:\Users\phane\Desktop\streamguard

python streaming/kafka_processor.py
```

This consumes Kafka, writes to PostgreSQL, Elasticsearch, and Parquet under `data/`.

### Terminal 4 — Event generator

```powershell
cd C:\Users\phane\Desktop\streamguard

python generator/generate_events.py --events 5000 --rate 200 --kafka-servers localhost:41922
```

### Terminal 5 — Frontend

```powershell
cd C:\Users\phane\Desktop\streamguard\frontend

$env:VITE_API_BASE_URL = "http://localhost:41827"
npm run dev
```

Dashboard: http://localhost:41731

---

## Option 2 — Full Docker stack

Starts infrastructure plus built backend and frontend containers. **Spark is not included** (optional profile).

```powershell
cd C:\Users\phane\Desktop\streamguard

docker compose up -d --build
```

This starts:
- `zookeeper`, `kafka`, `kafka-init`, `kafka-ui`
- `postgres`, `elasticsearch`
- `backend` (runs migrations + uvicorn on port 41827)
- `frontend` (serves built app on port 41731)

You still need a **stream processor** and **event generator** locally (Terminals 3 and 4 from Option 1), unless you use Spark instead.

```powershell
python streaming/kafka_processor.py
python generator/generate_events.py --events 5000 --rate 200 --kafka-servers localhost:41922
```

---

## Spark (optional)

Spark is **optional**. The Python processor (`streaming/kafka_processor.py`) implements the same pipeline for local development.

Spark services use Docker Compose profile `spark` and are **not** started by `docker compose up` by default.

### Start Spark cluster

```powershell
cd C:\Users\phane\Desktop\streamguard

docker compose --profile spark up -d spark-master spark-worker
```

- Spark master UI: http://localhost:8080
- Image: `bitnamilegacy/spark:3.5.3`

### Submit Spark Structured Streaming job

Requires infrastructure (`kafka`, `postgres`, `elasticsearch`) already running:

```powershell
docker compose exec spark-master bash /opt/streamguard/streaming/submit_stream.sh
```

This runs `spark-submit` against `streaming/spark_stream.py` with Kafka, PostgreSQL, Elasticsearch, and Parquet sinks.

**Do not run both** the Python processor and Spark job on the same consumer topic/group simultaneously — pick one processor.

---

## Generate test data

### Normal traffic

```powershell
cd C:\Users\phane\Desktop\streamguard

python generator/generate_events.py --events 10000 --rate 100 --users 1000 --products 500 --seed 42 --kafka-servers localhost:41922
```

### High volume

```powershell
python generator/generate_events.py --events 100000 --rate 500 --kafka-servers localhost:41922
```

### Generator flags

| Flag | Default | Description |
|------|---------|-------------|
| `--events` | 1000 | Number of events |
| `--rate` | 100 | Events/sec (`0` = max speed) |
| `--users` | 1000 | Synthetic user pool |
| `--products` | 500 | Synthetic product catalog |
| `--seed` | 42 | Reproducible random seed |
| `--fraud-rate` | 0.02 | Random fraud injection rate |
| `--kafka-servers` | `localhost:41922` | Kafka bootstrap servers |
| `--topic` | `ecommerce.events` | Kafka topic |
| `--stdout` | off | Print JSON to stdout instead of Kafka |
| `--scenario` | — | Generate a specific fraud scenario |

### Fraud scenarios

All valid `--scenario` values (from `generator/generate_events.py`):

| Scenario | Command |
|----------|---------|
| High-value anomaly | `python generator/generate_events.py --scenario high_value_anomaly --events 10 --rate 0 --kafka-servers localhost:41922` |
| Transaction burst | `python generator/generate_events.py --scenario transaction_burst --events 10 --rate 0 --kafka-servers localhost:41922` |
| Multiple failed payments | `python generator/generate_events.py --scenario multiple_failed_payments --events 10 --rate 0 --kafka-servers localhost:41922` |
| Geographic anomaly | `python generator/generate_events.py --scenario geographic_anomaly --events 10 --rate 0 --kafka-servers localhost:41922` |
| Device anomaly | `python generator/generate_events.py --scenario device_anomaly --events 10 --rate 0 --kafka-servers localhost:41922` |
| Repeated transaction | `python generator/generate_events.py --scenario repeated_transaction --events 10 --rate 0 --kafka-servers localhost:41922` |

Add `--stdout` to print events without Kafka.

---

## Verify the system

### Docker containers

```powershell
docker compose ps
docker compose logs kafka --tail 20
docker compose logs backend --tail 20
```

### Kafka topics

```powershell
docker compose exec kafka kafka-topics --bootstrap-server localhost:29092 --list
```

### Backend health

```powershell
curl http://localhost:41827/health
curl http://localhost:41827/api/v1/analytics/overview
curl http://localhost:41827/api/v1/fraud/summary
```

### Elasticsearch

```powershell
curl http://localhost:41601/_cluster/health
curl "http://localhost:41601/streamguard-events/_search?size=1"
```

### PostgreSQL

```powershell
docker compose exec postgres psql -U streamguard -d streamguard -c "SELECT COUNT(*) FROM streaming_metrics;"
docker compose exec postgres psql -U streamguard -d streamguard -c "SELECT COUNT(*) FROM fraud_alerts;"
```

### Frontend

Open http://localhost:41731 — metrics appear after processor + generator are running.

### Parquet data lake

```powershell
python scripts/inspect_data_lake.py --path data --layer raw
```

---

## Run tests

```powershell
cd C:\Users\phane\Desktop\streamguard

# Unit + API tests (no Docker required)
python -m pytest tests/ -v -m "not integration"

# Integration tests (requires Kafka running in Docker)
python -m pytest tests/integration/ -v -m integration
```

---

## Shutdown

### Stop Docker containers

```powershell
cd C:\Users\phane\Desktop\streamguard

docker compose down
```

Remove volumes (deletes database/data):

```powershell
docker compose down -v
```

### Stop local processes

Press `Ctrl+C` in each terminal running:
- `uvicorn` (backend)
- `python streaming/kafka_processor.py` (processor)
- `python generator/generate_events.py` (generator — exits on its own when done)
- `npm run dev` (frontend)

---

## Environment variables

Copy `.env.example` to `.env`. **No secrets require your input** — defaults work for local development.

| Variable | Default | Your input needed? |
|----------|---------|-------------------|
| `POSTGRES_USER` | `streamguard` | No |
| `POSTGRES_PASSWORD` | `streamguard_dev` | No (local dev only) |
| `POSTGRES_PORT` | `41432` | No |
| `DATABASE_URL` | `postgresql+asyncpg://streamguard:streamguard_dev@localhost:41432/streamguard` | No |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:41922` | No |
| `KAFKA_TOPIC_EVENTS` | `ecommerce.events` | No |
| `ELASTICSEARCH_URL` | `http://localhost:41601` | No |
| `BACKEND_PORT` | `41827` | No |
| `VITE_API_BASE_URL` | `http://localhost:41827` | No (set when running frontend locally) |
| `FRAUD_*` thresholds | See `.env.example` | No |

---

## Command reference (native commands only)

These are the underlying commands the project uses. All paths assume project root unless noted.

| Task | Command |
|------|---------|
| **Setup env file** | `Copy-Item .env.example .env` |
| **Install Python deps** | `pip install -r backend/requirements.txt -r generator/requirements.txt -r streaming/requirements.txt -r tests/requirements.txt` |
| **Install Node deps** | `cd frontend; npm install; cd ..` |
| **Start infrastructure** | `docker compose up -d zookeeper kafka kafka-init kafka-ui postgres elasticsearch` |
| **Start full Docker stack** | `docker compose up -d --build` |
| **Start Spark (optional)** | `docker compose --profile spark up -d spark-master spark-worker` |
| **Stop containers** | `docker compose down` |
| **Run migrations** | `cd backend; $env:PYTHONPATH=".."; alembic upgrade head` |
| **Run backend locally** | `cd backend; $env:PYTHONPATH=".."; uvicorn app.main:app --host 0.0.0.0 --port 41827 --reload` |
| **Run stream processor** | `python streaming/kafka_processor.py` |
| **Generate events** | `python generator/generate_events.py --events 5000 --rate 200 --kafka-servers localhost:41922` |
| **Submit Spark job** | `docker compose exec spark-master bash /opt/streamguard/streaming/submit_stream.sh` |
| **Run frontend locally** | `cd frontend; $env:VITE_API_BASE_URL="http://localhost:41827"; npm run dev` |
| **Run tests** | `python -m pytest tests/ -v -m "not integration"` |
| **Inspect data lake** | `python scripts/inspect_data_lake.py --path data --layer raw` |

---

## Startup order

1. Docker Desktop running
2. `docker compose up -d ...` (infrastructure or full stack)
3. Wait for Kafka + Postgres + Elasticsearch healthy (~60s)
4. `alembic upgrade head` (if backend run locally; Docker backend does this automatically)
5. Start **one** stream processor (`kafka_processor.py` **or** Spark job)
6. Generate events
7. Start frontend (if not using Docker frontend)
8. Open dashboard

---

## Known issues

| Issue | Cause | Fix |
|-------|-------|-----|
| `dockerDesktopLinuxEngine` not found | Docker Desktop not running | Start Docker Desktop, wait until Running |
| Empty dashboard | No processor or no events | Run processor + generator |
| Kafka connection refused | Kafka not healthy yet | Wait 60s, check `docker compose ps` |
| Backend DB error | Migrations not applied | `cd backend; alembic upgrade head` |
| Spark image pull fails | Bitnami moved images | Project uses `bitnamilegacy/spark:3.5.3` with `--profile spark` |
| Port conflict | Another app on same port | Check ports 41731, 41827, 41432, 41922, 41580, 41601 |

---

## API endpoints

| Method | Path | Description |
|--------|------|-------------|
| GET | `/health` | Service health |
| GET | `/api/v1/analytics/overview` | Dashboard overview |
| GET | `/api/v1/analytics/revenue` | Revenue trends |
| GET | `/api/v1/fraud/alerts` | Paginated fraud alerts |
| GET | `/api/v1/fraud/summary` | Fraud summary |
| GET | `/api/v1/stream/status` | Pipeline status |
| GET | `/api/v1/events/search` | Elasticsearch event search |

Full docs: http://localhost:41827/docs

---

## Project structure

```
streamguard/
├── backend/          # FastAPI + Alembic
├── frontend/         # React/TypeScript/Vite
├── streaming/        # kafka_processor.py, spark_stream.py
├── generator/        # generate_events.py
├── fraud/            # Shared schemas + fraud engine
├── data/             # Parquet data lake
├── tests/            # unit/, api/, integration/
├── docker-compose.yml
├── .env.example
└── README.md
```

---

## License

MIT — Portfolio/educational use.
