import sys
from pathlib import Path

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(ROOT / "backend"))

from app.core.database import Base, get_db
from app.main import app

TEST_DATABASE_URL = "sqlite+aiosqlite:///:memory:"


@pytest_asyncio.fixture
async def client():
    engine = create_async_engine(TEST_DATABASE_URL, echo=False)
    session_factory = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    async def override_get_db():
        async with session_factory() as session:
            yield session

    app.dependency_overrides[get_db] = override_get_db

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac

    app.dependency_overrides.clear()
    await engine.dispose()


@pytest.mark.asyncio
async def test_health_endpoint(client):
    response = await client.get("/health")
    assert response.status_code == 200
    data = response.json()
    assert data["status"] == "ok"
    assert "postgres" in data
    assert "kafka" in data


@pytest.mark.asyncio
async def test_analytics_overview(client):
    response = await client.get("/api/v1/analytics/overview")
    assert response.status_code == 200
    data = response.json()
    assert "total_events" in data
    assert "fraud_alerts" in data
    assert data["total_events"] == 0


@pytest.mark.asyncio
async def test_fraud_alerts_pagination(client):
    response = await client.get("/api/v1/fraud/alerts?page=1&page_size=10")
    assert response.status_code == 200
    data = response.json()
    assert "alerts" in data
    assert "meta" in data
    assert data["meta"]["page"] == 1
    assert data["alerts"] == []


@pytest.mark.asyncio
async def test_fraud_summary(client):
    response = await client.get("/api/v1/fraud/summary")
    assert response.status_code == 200
    data = response.json()
    assert "total_alerts" in data
    assert "risk_distribution" in data
    assert data["total_alerts"] == 0


@pytest.mark.asyncio
async def test_stream_status(client):
    response = await client.get("/api/v1/stream/status")
    assert response.status_code == 200
    data = response.json()
    assert "kafka" in data
    assert "postgres" in data


@pytest.mark.asyncio
async def test_events_search(client):
    response = await client.get("/api/v1/events/search?page=1")
    assert response.status_code == 200
    data = response.json()
    assert "events" in data


@pytest.mark.asyncio
async def test_fraud_alert_not_found(client):
    response = await client.get("/api/v1/fraud/alerts/nonexistent-id")
    assert response.status_code == 404
