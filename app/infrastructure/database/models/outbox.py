from datetime import datetime
from uuid import UUID

from sqlalchemy import CheckConstraint, DateTime, Index, Integer, String, Text, Uuid, func, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.domain.enums.statuses import OutboxStatus
from app.infrastructure.database.base import Base
from app.infrastructure.database.models.types import in_check, status_enum


class OutboxModel(Base):
    """Transactional outbox row.

    ``aggregate_id`` has no foreign key. A payment command and a later webhook
    wake-up share this table and point at different aggregates.
    """

    __tablename__ = "outbox"
    __table_args__ = (
        in_check("status", tuple(item.value for item in OutboxStatus), name="status"),
        CheckConstraint("jsonb_typeof(payload) = 'object'", name="payload_object"),
        CheckConstraint("octet_length(payload::text) <= 65536", name="payload_size"),
        CheckConstraint(
            "event_type ~ '^[a-z][a-z0-9_]*(\\.[a-z][a-z0-9_]*){0,8}$'",
            name="event_type",
        ),
        CheckConstraint("attempts >= 0 AND attempts <= 100", name="attempts"),
        CheckConstraint("last_error IS NULL OR char_length(last_error) <= 2000", name="last_error"),
        CheckConstraint("(locked_by IS NULL) = (locked_until IS NULL)", name="lease_pair"),
        CheckConstraint(
            "locked_by IS NULL OR "
            "(char_length(btrim(locked_by)) > 0 AND char_length(locked_by) <= 128)",
            name="locked_by",
        ),
        CheckConstraint("(status = 'published') = (published_at IS NOT NULL)", name="published_at"),
        CheckConstraint("status <> 'pending' OR locked_by IS NULL", name="pending_unlocked"),
        CheckConstraint(
            "status <> 'processing' OR locked_by IS NOT NULL", name="processing_locked"
        ),
        CheckConstraint("status <> 'published' OR locked_by IS NULL", name="published_unlocked"),
        Index("ix_outbox_aggregate_id", "aggregate_id"),
        Index(
            "ix_outbox_claimable",
            "next_attempt_at",
            "created_at",
            postgresql_where=text("status IN ('pending', 'processing')"),
        ),
    )

    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    aggregate_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    event_type: Mapped[str] = mapped_column(String(128), nullable=False)
    payload: Mapped[dict] = mapped_column(JSONB, nullable=False)
    status: Mapped[OutboxStatus] = mapped_column(
        status_enum(OutboxStatus, name="outbox_status"),
        nullable=False,
        server_default=text("'pending'"),
    )
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    next_attempt_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    locked_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    locked_by: Mapped[str | None] = mapped_column(String(128), nullable=True)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
