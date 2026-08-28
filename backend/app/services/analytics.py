import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from elasticsearch import AsyncElasticsearch
from kafka import KafkaAdminClient
from kafka.errors import NoBrokersAvailable
from sqlalchemy import case, func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.models.tables import FraudAlert, ProcessedEvent, StreamingMetric, StreamStatus

logger = logging.getLogger(__name__)

ORDER_EVENT_TYPES = ("order_placed", "payment_completed")


class HealthService:
    @staticmethod
    async def check_postgres(db: AsyncSession) -> str:
        try:
            await db.execute(text("SELECT 1"))
            return "healthy"
        except Exception as e:
            logger.error("PostgreSQL health check failed: %s", e)
            return "unhealthy"

    @staticmethod
    async def check_elasticsearch() -> str:
        try:
            async with AsyncElasticsearch(settings.elasticsearch_url) as es:
                health = await es.cluster.health()
                return health.get("status", "unknown")
        except Exception as e:
            logger.error("Elasticsearch health check failed: %s", e)
            return "unhealthy"

    @staticmethod
    def check_kafka() -> str:
        try:
            admin = KafkaAdminClient(
                bootstrap_servers=settings.kafka_bootstrap_servers.split(","),
                request_timeout_ms=5000,
            )
            admin.close()
            return "healthy"
        except (NoBrokersAvailable, Exception) as e:
            logger.error("Kafka health check failed: %s", e)
            return "unhealthy"


class AnalyticsService:
    @staticmethod
    async def get_overview(db: AsyncSession) -> dict[str, Any]:
        metrics_q = await db.execute(
            select(
                func.coalesce(func.sum(StreamingMetric.events_count), 0),
                func.coalesce(func.sum(StreamingMetric.revenue_total), 0),
                func.coalesce(func.sum(StreamingMetric.orders_count), 0),
                func.coalesce(func.max(StreamingMetric.active_users), 0),
                func.coalesce(func.sum(StreamingMetric.failed_payments), 0),
            )
        )
        row = metrics_q.one()
        total_events, revenue, orders, active_users, failed = row

        alerts_q = await db.execute(select(func.count()).select_from(FraudAlert))
        alert_count = alerts_q.scalar() or 0

        latest_q = await db.execute(
            select(StreamingMetric)
            .order_by(StreamingMetric.window_start.desc())
            .limit(2)
        )
        latest = latest_q.scalars().all()
        eps = 0.0
        if len(latest) >= 2:
            delta_events = latest[0].events_count
            delta_time = (latest[0].window_end - latest[0].window_start).total_seconds()
            eps = delta_events / max(delta_time, 1)
        elif latest:
            eps = latest[0].events_count / 60.0

        return {
            "total_events": int(total_events),
            "events_per_second": round(eps, 2),
            "total_revenue": float(revenue),
            "total_orders": int(orders),
            "active_users": int(active_users),
            "failed_payments": int(failed),
            "fraud_alerts": int(alert_count),
        }

    @staticmethod
    async def get_revenue(db: AsyncSession, limit: int = 24) -> dict[str, Any]:
        result = await db.execute(
            select(StreamingMetric)
            .order_by(StreamingMetric.window_start.desc())
            .limit(limit)
        )
        rows = list(reversed(result.scalars().all()))
        data = []
        total_rev = 0.0
        total_orders = 0
        for r in rows:
            aov = r.revenue_total / r.orders_count if r.orders_count else 0
            data.append({
                "window_start": r.window_start,
                "revenue": r.revenue_total,
                "orders": r.orders_count,
                "average_order_value": round(aov, 2),
            })
            total_rev += r.revenue_total
            total_orders += r.orders_count
        aov_total = total_rev / total_orders if total_orders else 0
        return {
            "data": data,
            "total_revenue": round(total_rev, 2),
            "total_orders": total_orders,
            "average_order_value": round(aov_total, 2),
        }

    @staticmethod
    async def get_orders(db: AsyncSession, limit: int = 24) -> dict[str, Any]:
        result = await db.execute(
            select(StreamingMetric.window_start, StreamingMetric.orders_count)
            .order_by(StreamingMetric.window_start.desc())
            .limit(limit)
        )
        rows = list(reversed(result.all()))
        return {"orders_trend": [{"window_start": r[0], "orders": r[1]} for r in rows]}

    @staticmethod
    async def get_products(db: AsyncSession) -> dict[str, Any]:
        # Derive from streaming metrics + fraud/product tables if populated
        # Use streaming data for demo when product table empty
        from app.models.tables import Product
        result = await db.execute(
            select(Product).order_by(Product.revenue.desc()).limit(10)
        )
        products = result.scalars().all()
        if products:
            top = [
                {
                    "product_id": p.product_id,
                    "name": p.name,
                    "category": p.category,
                    "views": p.view_count,
                    "orders": p.order_count,
                    "revenue": p.revenue,
                    "conversion_rate": round(p.order_count / max(p.view_count, 1) * 100, 2),
                }
                for p in products
            ]
            return {
                "top_products": top,
                "total_views": sum(p.view_count for p in products),
                "total_orders": sum(p.order_count for p in products),
            }
        return {"top_products": [], "total_views": 0, "total_orders": 0}

    @staticmethod
    async def get_customers(db: AsyncSession) -> dict[str, Any]:
        from app.models.tables import Order, UserRecord

        # The customers endpoint has no period query parameter today, so the
        # dashboard treats "current" customer analytics as the trailing 24h.
        period_start = datetime.now(timezone.utc) - timedelta(hours=24)

        total_q = await db.execute(select(func.count()).select_from(UserRecord))
        total = total_q.scalar() or 0

        active_q = await db.execute(
            select(func.count())
            .select_from(UserRecord)
            .where(UserRecord.last_seen >= period_start)
        )
        active = active_q.scalar() or 0

        new_q = await db.execute(
            select(func.count())
            .select_from(UserRecord)
            .where(UserRecord.registered_at >= period_start)
        )
        new_users = new_q.scalar() or 0

        converted_q = await db.execute(
            select(func.count(func.distinct(Order.user_id)))
            .select_from(Order)
            .where(Order.created_at >= period_start)
        )
        converted_users = converted_q.scalar() or 0

        orders_q = await db.execute(
            select(func.count())
            .select_from(Order)
            .where(Order.created_at >= period_start)
        )
        period_orders = orders_q.scalar() or 0

        conversion_rate = (converted_users / active * 100.0) if active else 0.0
        average_orders_per_user = (period_orders / active) if active else 0.0

        return {
            "active_users": int(active),
            "new_users": int(new_users),
            "total_users": int(total),
            "conversion_rate": round(conversion_rate, 2),
            "average_orders_per_user": round(average_orders_per_user, 2),
        }

    @staticmethod
    async def get_regions(db: AsyncSession) -> list[dict[str, Any]]:
        order_count = case(
            (ProcessedEvent.event_type.in_(ORDER_EVENT_TYPES), 1),
            else_=0,
        )
        revenue = case(
            (ProcessedEvent.event_type.in_(ORDER_EVENT_TYPES), func.coalesce(ProcessedEvent.amount, 0.0)),
            else_=0.0,
        )
        result = await db.execute(
            select(
                ProcessedEvent.country,
                func.count().label("events"),
                func.coalesce(func.sum(order_count), 0).label("orders"),
                func.coalesce(func.sum(revenue), 0.0).label("revenue"),
            )
            .where(ProcessedEvent.country.is_not(None))
            .group_by(ProcessedEvent.country)
            .order_by(func.count().desc())
        )
        return [
            {
                "country": row.country,
                "events": int(row.events),
                "orders": int(row.orders),
                "revenue": round(float(row.revenue), 2),
            }
            for row in result.all()
        ]


class FraudService:
    @staticmethod
    async def list_alerts(
        db: AsyncSession, page: int = 1, page_size: int = 20, risk_level: Optional[str] = None
    ) -> tuple[list[FraudAlert], int]:
        query = select(FraudAlert)
        count_query = select(func.count()).select_from(FraudAlert)
        if risk_level:
            query = query.where(FraudAlert.risk_level == risk_level.upper())
            count_query = count_query.where(FraudAlert.risk_level == risk_level.upper())
        total = (await db.execute(count_query)).scalar() or 0
        offset = (page - 1) * page_size
        result = await db.execute(
            query.order_by(FraudAlert.created_at.desc()).offset(offset).limit(page_size)
        )
        return list(result.scalars().all()), total

    @staticmethod
    async def get_alert(db: AsyncSession, alert_id: str) -> Optional[FraudAlert]:
        result = await db.execute(select(FraudAlert).where(FraudAlert.alert_id == alert_id))
        return result.scalar_one_or_none()

    @staticmethod
    async def get_summary(db: AsyncSession) -> dict[str, Any]:
        total_q = await db.execute(select(func.count()).select_from(FraudAlert))
        total = total_q.scalar() or 0
        levels = {}
        for level in ["CRITICAL", "HIGH", "MEDIUM", "LOW"]:
            q = await db.execute(
                select(func.count()).select_from(FraudAlert).where(FraudAlert.risk_level == level)
            )
            levels[level.lower()] = q.scalar() or 0
        avg_q = await db.execute(select(func.avg(FraudAlert.risk_score)))
        avg_score = avg_q.scalar() or 0
        return {
            "total_alerts": total,
            "high_risk": levels.get("high", 0),
            "critical": levels.get("critical", 0),
            "medium": levels.get("medium", 0),
            "low": levels.get("low", 0),
            "average_risk_score": round(float(avg_score), 2),
            "risk_distribution": levels,
        }


class StreamService:
    @staticmethod
    async def get_status(db: AsyncSession) -> dict[str, Any]:
        kafka_status = HealthService.check_kafka()
        es_status = await HealthService.check_elasticsearch()
        pg_status = "healthy"
        try:
            await db.execute(text("SELECT 1"))
        except Exception:
            pg_status = "unhealthy"

        status_q = await db.execute(select(StreamStatus))
        statuses = {s.component: s for s in status_q.scalars().all()}
        spark = statuses.get("spark")
        processor = statuses.get("processor")

        return {
            "kafka": kafka_status,
            "spark": spark.status if spark else "unknown",
            "postgres": pg_status,
            "elasticsearch": es_status,
            "last_processed_event": processor.last_event_at if processor else None,
            "events_processed": processor.events_processed if processor else 0,
            "processing_errors": processor.errors_count if processor else 0,
        }

    @staticmethod
    async def get_metrics(db: AsyncSession, limit: int = 20) -> dict[str, Any]:
        result = await db.execute(
            select(StreamingMetric)
            .order_by(StreamingMetric.window_start.desc())
            .limit(limit)
        )
        rows = result.scalars().all()
        metrics = [
            {
                "window_start": r.window_start.isoformat(),
                "window_end": r.window_end.isoformat(),
                "events_count": r.events_count,
                "orders_count": r.orders_count,
                "revenue_total": r.revenue_total,
                "failed_payments": r.failed_payments,
                "active_users": r.active_users,
            }
            for r in rows
        ]
        latest = rows[0] if rows else None
        return {
            "metrics": metrics,
            "latest_events_per_minute": latest.events_count if latest else 0,
            "latest_orders_per_minute": latest.orders_count if latest else 0,
            "latest_revenue_per_minute": latest.revenue_total if latest else 0.0,
        }


class EventSearchService:
    @staticmethod
    async def search(
        query: Optional[str] = None,
        event_type: Optional[str] = None,
        user_id: Optional[str] = None,
        page: int = 1,
        page_size: int = 20,
    ) -> dict[str, Any]:
        try:
            async with AsyncElasticsearch(settings.elasticsearch_url) as es:
                must = []
                if query:
                    must.append({"multi_match": {"query": query, "fields": ["event_type", "user_id", "product_id"]}})
                if event_type:
                    must.append({"term": {"event_type": event_type}})
                if user_id:
                    must.append({"term": {"user_id": user_id}})
                body: dict[str, Any] = {"query": {"bool": {"must": must}}} if must else {"query": {"match_all": {}}}
                body["from"] = (page - 1) * page_size
                body["size"] = page_size
                body["sort"] = [{"timestamp": "desc"}]
                result = await es.search(index=settings.elasticsearch_index_events, body=body)
                hits = result["hits"]["hits"]
                total = result["hits"]["total"]["value"]
                events = [h["_source"] for h in hits]
                return {"events": events, "total": total, "page": page, "page_size": page_size}
        except Exception as e:
            logger.error("Event search failed: %s", e)
            raise RuntimeError("Event search failed") from e
