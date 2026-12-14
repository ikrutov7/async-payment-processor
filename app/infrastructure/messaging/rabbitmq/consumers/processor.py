"""Adapt a ``payment.created`` delivery to the processing service.

The gateway implementation is injected into the service. This module does not
construct ``FakePaymentGateway``.
"""

from uuid import UUID

from app.application.services.process_payment_created import ProcessPaymentCreatedService
from app.domain.exceptions.payment import PaymentNotFound
from app.infrastructure.messaging.rabbitmq.retry import PoisonMessage
from app.infrastructure.messaging.rabbitmq.schema import PaymentCreatedEnvelope


class PaymentCreatedProcessor:
    """Run the processing service and turn a missing payment into poison."""

    def __init__(self, service: ProcessPaymentCreatedService) -> None:
        self._service = service

    async def handle(self, event: PaymentCreatedEnvelope) -> None:
        _require_same_payment(event)
        try:
            await self._service.execute(
                event_id=event.event_id,
                payment_id=event.payment_id,
                event_type=event.event_type,
            )
        except PaymentNotFound as exc:
            raise PoisonMessage("payment_not_found") from exc


def _require_same_payment(event: PaymentCreatedEnvelope) -> None:
    raw = event.payload.get("payment_id")
    if raw is None:
        return
    try:
        payload_id = UUID(str(raw))
    except (TypeError, ValueError) as exc:
        raise PoisonMessage("invalid_payment_created") from exc
    if payload_id != event.payment_id:
        raise PoisonMessage("payment_id_mismatch")
