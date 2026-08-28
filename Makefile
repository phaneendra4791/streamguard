.PHONY: setup up down infra generate stream stream-local stream-spark backend frontend test lint inspect-lake clean

PYTHON ?= python
PIP ?= pip

setup:
	copy .env.example .env
	$(PIP) install -r backend/requirements.txt
	$(PIP) install -r generator/requirements.txt
	$(PIP) install -r streaming/requirements.txt
	$(PIP) install -r tests/requirements.txt
	cd frontend && npm install

up:
	docker compose up -d --build

down:
	docker compose down

infra:
	docker compose up -d zookeeper kafka kafka-init kafka-ui postgres elasticsearch

spark:
	docker compose --profile spark up -d spark-master spark-worker

generate:
	$(PYTHON) generator/generate_events.py --events 5000 --rate 200 --kafka-servers localhost:41922

generate-fraud:
	$(PYTHON) generator/generate_events.py --scenario high_value_anomaly --events 20 --stdout

stream-local:
	$(PYTHON) streaming/kafka_processor.py

stream-spark:
	docker compose exec spark-master bash /opt/streamguard/streaming/submit_stream.sh

backend:
	cd backend && alembic upgrade head && uvicorn app.main:app --host 0.0.0.0 --port 41827 --reload

frontend:
	cd frontend && npm run dev

test:
	$(PYTHON) -m pytest tests/ -v

lint:
	$(PYTHON) -m compileall fraud generator streaming backend/app

inspect-lake:
	$(PYTHON) scripts/inspect_data_lake.py --path data

clean:
	docker compose down -v
	rmdir /s /q data\raw\year=* 2>nul || exit 0
