"""Initial schema

Revision ID: 001
Revises:
Create Date: 2026-08-27
"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "001"
down_revision: Union[str, None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "streaming_metrics",
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column("window_start", sa.DateTime(timezone=True), nullable=False),
        sa.Column("window_end", sa.DateTime(timezone=True), nullable=False),
        sa.Column("events_count", sa.Integer(), default=0),
        sa.Column("orders_count", sa.Integer(), default=0),
        sa.Column("revenue_total", sa.Float(), default=0.0),
        sa.Column("failed_payments", sa.Integer(), default=0),
        sa.Column("active_users", sa.Integer(), default=0),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now()),
    )
    op.create_index("ix_streaming_metrics_window_start", "streaming_metrics", ["window_start"])

    op.create_table(
        "fraud_alerts",
        sa.Column("alert_id", sa.String(36), primary_key=True),
        sa.Column("event_id", sa.String(36), nullable=False),
        sa.Column("user_id", sa.String(64), nullable=False),
        sa.Column("transaction_id", sa.String(64), nullable=True),
        sa.Column("risk_score", sa.Integer(), nullable=False),
        sa.Column("risk_level", sa.String(16), nullable=False),
        sa.Column("reasons", sa.Text(), nullable=False),
        sa.Column("event_type", sa.String(64), nullable=False),
        sa.Column("amount", sa.Float(), nullable=True),
        sa.Column("timestamp", sa.String(64), nullable=False),
        sa.Column("fraud_scenario", sa.String(64), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now()),
    )
    op.create_index("ix_fraud_alerts_event_id", "fraud_alerts", ["event_id"])
    op.create_index("ix_fraud_alerts_user_id", "fraud_alerts", ["user_id"])
    op.create_index("ix_fraud_alerts_risk_score", "fraud_alerts", ["risk_score"])
    op.create_index("ix_fraud_alerts_risk_level", "fraud_alerts", ["risk_level"])
    op.create_index("ix_fraud_alerts_created_at", "fraud_alerts", ["created_at"])
    op.create_index("ix_fraud_alerts_risk_level_created", "fraud_alerts", ["risk_level", "created_at"])

    op.create_table(
        "products",
        sa.Column("product_id", sa.String(32), primary_key=True),
        sa.Column("name", sa.String(256), nullable=False),
        sa.Column("category", sa.String(64), nullable=False),
        sa.Column("price", sa.Float(), nullable=False),
        sa.Column("view_count", sa.Integer(), default=0),
        sa.Column("order_count", sa.Integer(), default=0),
        sa.Column("revenue", sa.Float(), default=0.0),
    )
    op.create_index("ix_products_category", "products", ["category"])

    op.create_table(
        "users",
        sa.Column("user_id", sa.String(64), primary_key=True),
        sa.Column("registered_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_seen", sa.DateTime(timezone=True), nullable=True),
        sa.Column("order_count", sa.Integer(), default=0),
        sa.Column("total_spent", sa.Float(), default=0.0),
    )

    op.create_table(
        "orders",
        sa.Column("order_id", sa.String(32), primary_key=True),
        sa.Column("user_id", sa.String(64), nullable=False),
        sa.Column("total_amount", sa.Float(), nullable=False),
        sa.Column("status", sa.String(32), default="completed"),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now()),
    )
    op.create_index("ix_orders_user_id", "orders", ["user_id"])
    op.create_index("ix_orders_created_at", "orders", ["created_at"])

    op.create_table(
        "payments",
        sa.Column("transaction_id", sa.String(64), primary_key=True),
        sa.Column("order_id", sa.String(32), nullable=True),
        sa.Column("user_id", sa.String(64), nullable=False),
        sa.Column("amount", sa.Float(), nullable=False),
        sa.Column("status", sa.String(32), nullable=False),
        sa.Column("payment_method", sa.String(32), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now()),
    )
    op.create_index("ix_payments_order_id", "payments", ["order_id"])
    op.create_index("ix_payments_user_id", "payments", ["user_id"])
    op.create_index("ix_payments_status", "payments", ["status"])

    op.create_table(
        "stream_status",
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column("component", sa.String(64), unique=True),
        sa.Column("status", sa.String(32)),
        sa.Column("last_event_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("events_processed", sa.Integer(), default=0),
        sa.Column("errors_count", sa.Integer(), default=0),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now()),
    )


def downgrade() -> None:
    op.drop_table("stream_status")
    op.drop_table("payments")
    op.drop_table("orders")
    op.drop_table("users")
    op.drop_table("products")
    op.drop_table("fraud_alerts")
    op.drop_table("streaming_metrics")
