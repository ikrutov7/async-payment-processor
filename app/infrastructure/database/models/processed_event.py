from datetime import datetime
from uuid import UUID

from sqlalchemy import CheckConstraint, DateTime, ForeignKey, Index, String, Uuid, func
from sqlalchemy.orm import Mapped, mapped_column

from app.infrastructure.database.base import Base


class ProcessedEventModel(Base):
    """Inbox of broker events whose effect is already committed.

    ``event_id`` is the primary key, so a second insert of the same id fails.
    The payment row is locked separately while the effect is written.
    """

    __tablename__ = "processed_events"
    __table_args__ = (
        CheckConstraint(
            "event_type ~ '^[a-z][a-z0-9_]*(\\.[a-z][a-z0-9_]*){0,8}$'",
            name="event_type",
        ),
        Index("ix_processed_events_payment_id", "payment_id"),
    )

    event_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    payment_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey(
            "payments.id", ondelete="RESTRICT", name="fk_processed_events_payment_id_payments"
        ),
        nullable=False,
    )
    event_type: Mapped[str] = mapped_column(String(), nullable=False)
    processed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
