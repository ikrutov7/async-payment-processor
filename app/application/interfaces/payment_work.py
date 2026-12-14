from types import TracebackType
from typing import Protocol, Self

from app.application.interfaces.repositories import (
    OutboxRepository,
    PaymentRepository,
    ProcessedEventRepository,
    WebhookDeliveryRepository,
)


class PaymentWork(Protocol):
    """One PostgreSQL transaction for the payment use cases.

    Repositories share this unit of work. ``commit`` makes every write in the
    context durable. Leaving the context without ``commit`` discards them.
    Gateway and webhook HTTP calls stay outside the context.
    """

    payments: PaymentRepository
    outbox: OutboxRepository
    webhook_deliveries: WebhookDeliveryRepository
    processed_events: ProcessedEventRepository

    async def __aenter__(self) -> Self:
        """Open the transaction."""

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Close the transaction, rolling back when ``commit`` was not called."""

    async def commit(self) -> None:
        """Persist every write made through this unit of work."""

    async def rollback(self) -> None:
        """Discard every write made through this unit of work."""
