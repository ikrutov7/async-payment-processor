from datetime import datetime, timedelta
from typing import Protocol
from uuid import UUID

from app.domain.entities.outbox import OutboxMessage
from app.domain.entities.payment import Payment
from app.domain.entities.processed_event import ProcessedEvent
from app.domain.entities.webhook_delivery import WebhookDelivery
from app.domain.enums.statuses import PaymentStatus


class PaymentRepository(Protocol):
    async def add(self, payment: Payment) -> None:
        """Insert a payment. The caller commits."""

    async def get(self, payment_id: UUID) -> Payment | None:
        """Return the payment or ``None``."""

    async def get_for_update(self, payment_id: UUID) -> Payment | None:
        """Lock the payment row until the caller commits or rolls back."""

    async def find_by_idempotency(
        self, *, api_key_hash: str, idempotency_key: str
    ) -> Payment | None:
        """Return the payment already stored for this client key and idempotency key."""

    async def mark_terminal(
        self,
        payment_id: UUID,
        *,
        status: PaymentStatus,
        processed_at: datetime,
    ) -> bool:
        """Set a terminal status when the row is still pending."""


class OutboxRepository(Protocol):
    async def add(self, message: OutboxMessage) -> None:
        """Insert an outbox row. The caller commits."""

    async def get(self, message_id: UUID) -> OutboxMessage | None:
        """Return the outbox row or ``None``."""

    async def claim_due(
        self,
        *,
        worker_id: str,
        now: datetime,
        lease: timedelta,
        limit: int = 50,
        event_types: tuple[str, ...] | None = None,
    ) -> list[OutboxMessage]:
        """Lock due rows for this worker until the lease ends.

        ``event_types`` limits the claim to routes this publisher can send.
        ``None`` claims every due type.
        """

    async def mark_published(
        self, message_id: UUID, *, worker_id: str, published_at: datetime
    ) -> bool:
        """Mark the row published when this worker still owns the lease."""

    async def reschedule(
        self,
        message_id: UUID,
        *,
        worker_id: str,
        next_attempt_at: datetime,
        last_error: str,
    ) -> bool:
        """Release the lease and schedule another attempt."""


class WebhookDeliveryRepository(Protocol):
    async def add(self, delivery: WebhookDelivery) -> None:
        """Insert a delivery. The caller commits."""

    async def get(self, delivery_id: UUID) -> WebhookDelivery | None:
        """Return the delivery or ``None``."""

    async def find_by_event_id(self, event_id: UUID) -> WebhookDelivery | None:
        """Return the delivery for a stable event id."""

    async def claim_due(
        self,
        *,
        now: datetime,
        lease: timedelta,
        limit: int = 50,
    ) -> list[WebhookDelivery]:
        """Lock due deliveries until the lease ends."""

    async def mark_delivered(
        self,
        delivery_id: UUID,
        *,
        locked_until: datetime,
        delivered_at: datetime,
    ) -> bool:
        """Record success for the lease identified by ``locked_until``."""

    async def reschedule(
        self,
        delivery_id: UUID,
        *,
        locked_until: datetime,
        next_attempt_at: datetime,
        last_error: str,
    ) -> bool:
        """Release the lease and schedule another attempt."""

    async def mark_failed(
        self,
        delivery_id: UUID,
        *,
        locked_until: datetime,
        last_error: str,
    ) -> bool:
        """Record a terminal delivery failure for the current lease."""


class ProcessedEventRepository(Protocol):
    async def get(self, event_id: UUID) -> ProcessedEvent | None:
        """Return the inbox row or ``None``."""

    async def add(self, event: ProcessedEvent) -> None:
        """Insert an inbox row. A duplicate ``event_id`` raises."""
