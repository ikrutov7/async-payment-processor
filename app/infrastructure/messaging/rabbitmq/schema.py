"""Broker envelope for ``payment.created``.

The outbox row keeps the internal type ``payment.processing_requested``. The
relay publisher wraps that payload in this envelope and routes it as
``payment.created``. ``event_id`` is the outbox id, so a retry republishes the
same id. ``correlation_id`` is the payment id.
"""

from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, field_validator

from app.infrastructure.messaging.rabbitmq.topology import PAYMENT_CREATED


class PaymentCreatedEnvelope(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_id: UUID
    event_type: Literal["payment.created"]
    payment_id: UUID
    occurred_at: datetime
    correlation_id: UUID
    payload: dict[str, Any]

    @field_validator("occurred_at")
    @classmethod
    def occurred_at_is_aware(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("occurred_at must be timezone-aware")
        return value

    @classmethod
    def from_outbox(cls, *, message_id: UUID, payload: dict[str, Any]) -> "PaymentCreatedEnvelope":
        try:
            payment_id = UUID(str(payload["payment_id"]))
            occurred_at = datetime.fromisoformat(str(payload["occurred_at"]))
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError("outbox payload is not a payment.created body") from exc
        return cls(
            event_id=message_id,
            event_type=PAYMENT_CREATED,
            payment_id=payment_id,
            occurred_at=occurred_at,
            correlation_id=payment_id,
            payload=dict(payload),
        )

    def body(self) -> dict[str, Any]:
        return self.model_dump(mode="json")
