# StreamGuard PowerShell Commands (Windows equivalent of Makefile)

function sg-setup {
    Copy-Item .env.example .env -ErrorAction SilentlyContinue
    pip install -r backend/requirements.txt
    pip install -r generator/requirements.txt
    pip install -r streaming/requirements.txt
    pip install -r tests/requirements.txt
    Push-Location frontend; npm install; Pop-Location
}

function sg-up { docker compose up -d --build }
function sg-down { docker compose down }
function sg-infra { docker compose up -d zookeeper kafka kafka-init kafka-ui postgres elasticsearch }
function sg-spark { docker compose --profile spark up -d spark-master spark-worker }
function sg-generate { python generator/generate_events.py --events 5000 --rate 200 --kafka-servers 127.0.0.1:41922 }
function sg-stream { python streaming/kafka_processor.py }
function sg-backend { Push-Location backend; alembic upgrade head; uvicorn app.main:app --host 0.0.0.0 --port 41827 --reload; Pop-Location }
function sg-frontend { Push-Location frontend; npm run dev; Pop-Location }
function sg-test { python -m pytest tests/ -v }
function sg-inspect { python scripts/inspect_data_lake.py --path data }

Write-Host "StreamGuard commands loaded: sg-setup, sg-up, sg-down, sg-infra, sg-generate, sg-stream, sg-backend, sg-frontend, sg-test, sg-inspect"
