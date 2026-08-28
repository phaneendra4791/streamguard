import math

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.schemas.responses import (
    CustomerMetric,
    EventSearchResponse,
    FraudAlertListResponse,
    FraudAlertResponse,
    FraudSummaryResponse,
    HealthResponse,
    OverviewResponse,
    PaginationMeta,
    ProductsResponse,
    RegionMetric,
    RevenueResponse,
    StreamMetricsResponse,
    StreamStatusResponse,
)
from app.services.analytics import (
    AnalyticsService,
    EventSearchService,
    FraudService,
    HealthService,
    StreamService,
)

router = APIRouter()


@router.get("/health", response_model=HealthResponse, tags=["health"])
async def health(db: AsyncSession = Depends(get_db)):
    from datetime import datetime, timezone
    return HealthResponse(
        status="ok",
        postgres=await HealthService.check_postgres(db),
        elasticsearch=await HealthService.check_elasticsearch(),
        kafka=HealthService.check_kafka(),
        timestamp=datetime.now(timezone.utc),
    )


analytics_router = APIRouter(prefix="/api/v1/analytics", tags=["analytics"])


@analytics_router.get("/overview", response_model=OverviewResponse)
async def analytics_overview(db: AsyncSession = Depends(get_db)):
    data = await AnalyticsService.get_overview(db)
    return OverviewResponse(**data)


@analytics_router.get("/revenue", response_model=RevenueResponse)
async def analytics_revenue(db: AsyncSession = Depends(get_db), limit: int = Query(24, ge=1, le=168)):
    data = await AnalyticsService.get_revenue(db, limit)
    return RevenueResponse(**data)


@analytics_router.get("/orders")
async def analytics_orders(db: AsyncSession = Depends(get_db)):
    return await AnalyticsService.get_orders(db)


@analytics_router.get("/products", response_model=ProductsResponse)
async def analytics_products(db: AsyncSession = Depends(get_db)):
    data = await AnalyticsService.get_products(db)
    return ProductsResponse(**data)


@analytics_router.get("/customers", response_model=CustomerMetric)
async def analytics_customers(db: AsyncSession = Depends(get_db)):
    data = await AnalyticsService.get_customers(db)
    return CustomerMetric(**data)


@analytics_router.get("/regions", response_model=list[RegionMetric])
async def analytics_regions(db: AsyncSession = Depends(get_db)):
    return await AnalyticsService.get_regions(db)


fraud_router = APIRouter(prefix="/api/v1/fraud", tags=["fraud"])


@fraud_router.get("/alerts", response_model=FraudAlertListResponse)
async def fraud_alerts(
    db: AsyncSession = Depends(get_db),
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=100),
    risk_level: str | None = None,
):
    alerts, total = await FraudService.list_alerts(db, page, page_size, risk_level)
    return FraudAlertListResponse(
        alerts=[
            FraudAlertResponse(
                alert_id=a.alert_id,
                event_id=a.event_id,
                user_id=a.user_id,
                transaction_id=a.transaction_id,
                risk_score=a.risk_score,
                risk_level=a.risk_level,
                reasons=a.reasons.split("|") if "|" in (a.reasons or "") else [a.reasons or ""],
                event_type=a.event_type,
                amount=a.amount,
                timestamp=a.timestamp,
                fraud_scenario=a.fraud_scenario,
                created_at=a.created_at,
            )
            for a in alerts
        ],
        meta=PaginationMeta(
            page=page,
            page_size=page_size,
            total=total,
            total_pages=max(1, math.ceil(total / page_size)),
        ),
    )


@fraud_router.get("/alerts/{alert_id}", response_model=FraudAlertResponse)
async def fraud_alert_detail(alert_id: str, db: AsyncSession = Depends(get_db)):
    alert = await FraudService.get_alert(db, alert_id)
    if not alert:
        raise HTTPException(status_code=404, detail="Alert not found")
    return FraudAlertResponse(
        alert_id=alert.alert_id,
        event_id=alert.event_id,
        user_id=alert.user_id,
        transaction_id=alert.transaction_id,
        risk_score=alert.risk_score,
        risk_level=alert.risk_level,
        reasons=alert.reasons.split("|") if "|" in (alert.reasons or "") else [alert.reasons or ""],
        event_type=alert.event_type,
        amount=alert.amount,
        timestamp=alert.timestamp,
        fraud_scenario=alert.fraud_scenario,
        created_at=alert.created_at,
    )


@fraud_router.get("/summary", response_model=FraudSummaryResponse)
async def fraud_summary(db: AsyncSession = Depends(get_db)):
    data = await FraudService.get_summary(db)
    return FraudSummaryResponse(**data)


stream_router = APIRouter(prefix="/api/v1/stream", tags=["stream"])


@stream_router.get("/status", response_model=StreamStatusResponse)
async def stream_status(db: AsyncSession = Depends(get_db)):
    data = await StreamService.get_status(db)
    return StreamStatusResponse(**data)


@stream_router.get("/metrics", response_model=StreamMetricsResponse)
async def stream_metrics(db: AsyncSession = Depends(get_db)):
    data = await StreamService.get_metrics(db)
    return StreamMetricsResponse(**data)


events_router = APIRouter(prefix="/api/v1/events", tags=["events"])


@events_router.get("/search", response_model=EventSearchResponse)
async def events_search(
    q: str | None = None,
    event_type: str | None = None,
    user_id: str | None = None,
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=100),
):
    data = await EventSearchService.search(q, event_type, user_id, page, page_size)
    return EventSearchResponse(**data)
