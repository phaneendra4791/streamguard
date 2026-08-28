"""Add event idempotency ledger

Revision ID: 002
Revises: 001
Create Date: 2026-08-28
"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "002"
down_revision: Union[str, None] = "001"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "processed_events",
        sa.Column("event_id", sa.String(64), primary_key=True),
        sa.Column("event_type", sa.String(64), nullable=False),
        sa.Column("user_id", sa.String(64), nullable=False),
        sa.Column("event_timestamp", sa.DateTime(timezone=True), nullable=False),
        sa.Column("product_id", sa.String(32), nullable=True),
        sa.Column("order_id", sa.String(32), nullable=True),
        sa.Column("transaction_id", sa.String(64), nullable=True),
        sa.Column("amount", sa.Float(), nullable=True),
        sa.Column("country", sa.String(64), nullable=True),
        sa.Column("region", sa.String(64), nullable=True),
        sa.Column("city", sa.String(128), nullable=True),
        sa.Column("kafka_topic", sa.String(128), nullable=True),
        sa.Column("kafka_partition", sa.Integer(), nullable=True),
        sa.Column("kafka_offset", sa.Integer(), nullable=True),
        sa.Column("postgres_persisted", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("elasticsearch_indexed", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("parquet_written", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("processed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now()),
    )
    op.create_index("ix_processed_events_event_type", "processed_events", ["event_type"])
    op.create_index("ix_processed_events_user_id", "processed_events", ["user_id"])
    op.create_index("ix_processed_events_event_timestamp", "processed_events", ["event_timestamp"])
    op.create_index("ix_processed_events_product_id", "processed_events", ["product_id"])
    op.create_index("ix_processed_events_order_id", "processed_events", ["order_id"])
    op.create_index("ix_processed_events_transaction_id", "processed_events", ["transaction_id"])
    op.create_index("ix_processed_events_country", "processed_events", ["country"])
    op.create_index("ix_processed_events_type_timestamp", "processed_events", ["event_type", "event_timestamp"])
    op.create_index("ix_processed_events_country_timestamp", "processed_events", ["country", "event_timestamp"])

    op.create_table(
        "metric_active_users",
        sa.Column("window_id", sa.String(36), nullable=False),
        sa.Column("user_id", sa.String(64), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now()),
        sa.PrimaryKeyConstraint("window_id", "user_id"),
    )


def downgrade() -> None:
    op.drop_table("metric_active_users")
    op.drop_index("ix_processed_events_country_timestamp", table_name="processed_events")
    op.drop_index("ix_processed_events_type_timestamp", table_name="processed_events")
    op.drop_index("ix_processed_events_country", table_name="processed_events")
    op.drop_index("ix_processed_events_transaction_id", table_name="processed_events")
    op.drop_index("ix_processed_events_order_id", table_name="processed_events")
    op.drop_index("ix_processed_events_product_id", table_name="processed_events")
    op.drop_index("ix_processed_events_event_timestamp", table_name="processed_events")
    op.drop_index("ix_processed_events_user_id", table_name="processed_events")
    op.drop_index("ix_processed_events_event_type", table_name="processed_events")
    op.drop_table("processed_events")
