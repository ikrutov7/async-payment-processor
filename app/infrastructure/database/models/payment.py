from datetime import datetime
from decimal import Decimal
from uuid import UUID

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    Index,
    Numeric,
    String,
    Text,
    UniqueConstraint,
    Uuid,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.domain.enums.statuses import Currency, PaymentStatus
from app.infrastructure.database.base import Base
from app.infrastructure.database.models.types import in_check, status_enum


class PaymentModel(Base):
    """Payment row.

    Idempotency is unique per API key hash, not globally. The raw key is not a column.
    """

    __tablename__ = "payments"
    __table_args__ = (
        UniqueConstraint(
            "api_key_hash",
            "idempotency_key",
            name="uq_payments_api_key_hash_idempotency_key",
        ),
        in_check("currency", tuple(item.value for item in Currency), name="currency"),
        in_check("status", tuple(item.value for item in PaymentStatus), name="status"),
        CheckConstraint("amount > 0 AND amount <= 9999999999999999.99", name="amount_positive"),
        CheckConstraint("scale(amount) <= 2", name="amount_scale"),
        CheckConstraint("jsonb_typeof(metadata) = 'object'", name="metadata_object"),
        CheckConstraint("octet_length(metadata::text) <= 16384", name="metadata_size"),
        CheckConstraint("api_key_hash ~ '^[0-9a-f]{64}$'", name="api_key_hash_format"),
        CheckConstraint(
            "idempotency_key ~ '^[A-Za-z0-9_-]{1,255}$'", name="idempotency_key_format"
        ),
        CheckConstraint("request_hash ~ '^[0-9a-f]{64}$'", name="request_hash_format"),
        CheckConstraint(
            "description IS NULL OR "
            "(char_length(btrim(description)) > 0 AND char_length(description) <= 512)",
            name="description",
        ),
        CheckConstraint(
            "webhook_url IS NULL OR ("
            "char_length(webhook_url) <= 2048 AND webhook_url ~ '^https?://[^[:space:]]+$')",
            name="webhook_url",
        ),
        CheckConstraint(
            "(status = 'pending' AND processed_at IS NULL) OR "
            "(status IN ('succeeded', 'failed') AND processed_at IS NOT NULL "
            "AND processed_at >= created_at)",
            name="processed_at",
        ),
        Index("ix_payments_api_key_hash_created_at", "api_key_hash", "created_at"),
        Index("ix_payments_status_created_at", "status", "created_at"),
    )

    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    amount: Mapped[Decimal] = mapped_column(Numeric(18, 2), nullable=False)
    currency: Mapped[Currency] = mapped_column(
        status_enum(Currency, name="payment_currency", length=3),
        nullable=False,
    )
    description: Mapped[str | None] = mapped_column(String(512), nullable=True)
    metadata_json: Mapped[dict] = mapped_column(
        "metadata",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    )
    status: Mapped[PaymentStatus] = mapped_column(
        status_enum(PaymentStatus, name="payment_status"),
        nullable=False,
        server_default=text("'pending'"),
    )
    api_key_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    idempotency_key: Mapped[str] = mapped_column(String(255), nullable=False)
    request_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    webhook_url: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    processed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
