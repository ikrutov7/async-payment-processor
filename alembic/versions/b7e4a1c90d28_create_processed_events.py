"""create processed events

Revision ID: b7e4a1c90d28
Revises: cfc260fe8404
Create Date: 2026-12-14 15:10:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "b7e4a1c90d28"
down_revision: str | Sequence[str] | None = "cfc260fe8404"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_EVENT_TYPE = r"event_type ~ '^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*){0,8}$'"


def upgrade() -> None:
    """Upgrade schema."""
    op.create_table(
        "processed_events",
        sa.Column("event_id", sa.Uuid(), nullable=False),
        sa.Column("payment_id", sa.Uuid(), nullable=False),
        sa.Column("event_type", sa.String(), nullable=False),
        sa.Column(
            "processed_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(_EVENT_TYPE, name=op.f("ck_processed_events_event_type")),
        sa.ForeignKeyConstraint(
            ["payment_id"],
            ["payments.id"],
            name="fk_processed_events_payment_id_payments",
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("event_id", name=op.f("pk_processed_events")),
    )
    op.create_index(
        "ix_processed_events_payment_id",
        "processed_events",
        ["payment_id"],
        unique=False,
    )


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_index("ix_processed_events_payment_id", table_name="processed_events")
    op.drop_table("processed_events")
