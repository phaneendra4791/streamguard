from datetime import datetime
from typing import Any, Optional

from pydantic import BaseModel, Field


class HealthResponse(BaseModel):
    status: str
    postgres: str
    elasticsearch: str
    kafka: str
    timestamp: datetime


class PaginationMeta(BaseModel):
    page: int
    page_size: int
    total: int
    total_pages: int


class OverviewResponse(BaseModel):
    total_events: int
    events_per_second: float
    total_revenue: float
    total_orders: int
    active_users: int
    failed_payments: int
    fraud_alerts: int


class RevenuePoint(BaseModel):
    window_start: datetime
    revenue: float
    orders: int
    average_order_value: float


class RevenueResponse(BaseModel):
    data: list[RevenuePoint]
    total_revenue: float
    total_orders: int
    average_order_value: float


class ProductMetric(BaseModel):
    product_id: str
    name: str
    category: str
    views: int
    orders: int
    revenue: float
    conversion_rate: float


class ProductsResponse(BaseModel):
    top_products: list[ProductMetric]
    total_views: int
    total_orders: int


class CustomerMetric(BaseModel):
    active_users: int
    new_users: int
    total_users: int
    conversion_rate: float
    average_orders_per_user: float


class RegionMetric(BaseModel):
    country: str
    events: int
    orders: int
    revenue: float


class FraudAlertResponse(BaseModel):
    alert_id: str
    event_id: str
    user_id: str
    transaction_id: Optional[str]
    risk_score: int
    risk_level: str
    reasons: list[str]
    event_type: str
    amount: Optional[float]
    timestamp: str
    fraud_scenario: Optional[str]
    created_at: datetime


class FraudAlertListResponse(BaseModel):
    alerts: list[FraudAlertResponse]
    meta: PaginationMeta


class FraudSummaryResponse(BaseModel):
    total_alerts: int
    high_risk: int
    critical: int
    medium: int
    low: int
    average_risk_score: float
    risk_distribution: dict[str, int]


class StreamStatusResponse(BaseModel):
    kafka: str
    spark: str
    postgres: str
    elasticsearch: str
    last_processed_event: Optional[datetime]
    events_processed: int
    processing_errors: int


class StreamMetricsResponse(BaseModel):
    metrics: list[dict[str, Any]]
    latest_events_per_minute: int
    latest_orders_per_minute: int
    latest_revenue_per_minute: float


class EventSearchResponse(BaseModel):
    events: list[dict[str, Any]]
    total: int
    page: int
    page_size: int
