from datetime import datetime
from uuid import UUID

from sqlalchemy import CheckConstraint, DateTime, ForeignKey, Index, Integer, Text, Uuid, func, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.domain.enums.statuses import WebhookDeliveryStatus
from app.infrastructure.database.base import Base
from app.infrastructure.database.models.types import in_check, status_enum


class WebhookDeliveryModel(Base):
    """Merchant notification row. ``event_id`` is stable across retries."""

    __tablename__ = "webhook_deliveries"
    __table_args__ = (
        in_check(
            "status",
            tuple(item.value for item in WebhookDeliveryStatus),
            name="status",
        ),
        CheckConstraint("jsonb_typeof(payload) = 'object'", name="payload_object"),
        CheckConstraint("octet_length(payload::text) <= 65536", name="payload_size"),
        CheckConstraint(
            "char_length(webhook_url) <= 2048 AND webhook_url ~ '^https?://[^[:space:]]+$'",
            name="webhook_url",
        ),
        CheckConstraint("attempts >= 0 AND attempts <= 100", name="attempts"),
        CheckConstraint("last_error IS NULL OR char_length(last_error) <= 2000", name="last_error"),
        CheckConstraint("(status = 'succeeded') = (delivered_at IS NOT NULL)", name="delivered_at"),
        CheckConstraint("status <> 'pending' OR locked_until IS NULL", name="pending_unlocked"),
        CheckConstraint(
            "status <> 'processing' OR locked_until IS NOT NULL", name="processing_locked"
        ),
        CheckConstraint(
            "status NOT IN ('succeeded', 'failed') OR locked_until IS NULL",
            name="terminal_unlocked",
        ),
        Index("ix_webhook_deliveries_payment_id", "payment_id"),
        Index("uq_webhook_deliveries_event_id", "event_id", unique=True),
        Index(
            "ix_webhook_deliveries_claimable",
            "next_attempt_at",
            "created_at",
            postgresql_where=text("status IN ('pending', 'processing')"),
        ),
    )

    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    payment_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            "payments.id", ondelete="RESTRICT", name="fk_webhook_deliveries_payment_id_payments"
        ),
        nullable=False,
    )
    event_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    webhook_url: Mapped[str] = mapped_column(Text, nullable=False)
    payload: Mapped[dict] = mapped_column(JSONB, nullable=False)
    status: Mapped[WebhookDeliveryStatus] = mapped_column(
        status_enum(WebhookDeliveryStatus, name="webhook_delivery_status"),
        nullable=False,
        server_default=text("'pending'"),
    )
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    next_attempt_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    locked_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    delivered_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
