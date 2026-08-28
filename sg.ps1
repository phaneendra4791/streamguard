# StreamGuard CLI wrapper for Windows PowerShell
# Usage: .\sg.ps1 up
#        .\sg.ps1 setup
#        .\sg.ps1 generate

param(
    [Parameter(Position = 0)]
    [ValidateSet("setup", "up", "down", "infra", "spark", "generate", "stream", "backend", "frontend", "test", "inspect")]
    [string]$Command = "help"
)

$Root = $PSScriptRoot
Set-Location $Root

switch ($Command) {
    "setup" {
        Copy-Item .env.example .env -ErrorAction SilentlyContinue
        pip install -r backend/requirements.txt
        pip install -r generator/requirements.txt
        pip install -r streaming/requirements.txt
        pip install -r tests/requirements.txt
        Push-Location frontend; npm install; Pop-Location
        Write-Host "Setup complete."
    }
    "up"       { docker compose up -d --build }
    "down"     { docker compose down }
    "infra"    { docker compose up -d zookeeper kafka kafka-init kafka-ui postgres elasticsearch }
    "spark"    { docker compose --profile spark up -d spark-master spark-worker }
    "generate" { python generator/generate_events.py --events 5000 --rate 200 --kafka-servers 127.0.0.1:41922 }
    "stream"   { python streaming/kafka_processor.py }
    "backend"  { Push-Location backend; alembic upgrade head; uvicorn app.main:app --host 0.0.0.0 --port 41827 --reload; Pop-Location }
    "frontend" { Push-Location frontend; npm run dev; Pop-Location }
    "test"     { python -m pytest tests/ -v -m "not integration" }
    "inspect"  { python scripts/inspect_data_lake.py --path data }
    default {
        Write-Host @"
StreamGuard commands (run from project root):

  .\sg.ps1 setup     Install Python/Node dependencies
  .\sg.ps1 up        Start all Docker services
  .\sg.ps1 down      Stop Docker services
  .\sg.ps1 infra     Start Kafka, Postgres, ES (no Spark)
  .\sg.ps1 spark     Start Spark cluster (optional)
  .\sg.ps1 generate  Produce events to Kafka
  .\sg.ps1 stream    Run local Kafka processor
  .\sg.ps1 backend   Run FastAPI (port 41827)
  .\sg.ps1 frontend  Run React dev server (port 41731)
  .\sg.ps1 test      Run unit/API tests
  .\sg.ps1 inspect   Inspect Parquet data lake

Alternative: dot-source functions first, then use sg-up style:
  . .\scripts\commands.ps1
  sg-up
"@
    }
}
