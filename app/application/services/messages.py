from uuid import uuid4

from app.domain.entities.outbox import OutboxMessage
from app.domain.entities.payment import Payment
from app.domain.entities.webhook_delivery import WebhookDelivery
from app.domain.enums.statuses import OutboxStatus
from app.domain.events.payment import (
    PAYMENT_PROCESSING_REQUESTED,
    WEBHOOK_DELIVERY_REQUESTED,
    PaymentCreated,
)


def processing_requested(payment: Payment, event: PaymentCreated) -> OutboxMessage:
    """Outbox row that asks the relay to publish the payment.

    The stored type stays ``payment.processing_requested``. The broker publisher
    maps that row to the ``payment.created`` envelope.
    """
    return OutboxMessage(
        id=uuid4(),
        aggregate_id=payment.id,
        event_type=PAYMENT_PROCESSING_REQUESTED,
        payload=event.as_payload(),
        status=OutboxStatus.PENDING,
        attempts=0,
        next_attempt_at=payment.created_at,
        locked_until=None,
        locked_by=None,
        last_error=None,
        created_at=payment.created_at,
        published_at=None,
    )


def delivery_requested(delivery: WebhookDelivery, payment: Payment) -> OutboxMessage:
    """Outbox row that asks the relay to wake the webhook dispatcher."""
    return OutboxMessage(
        id=uuid4(),
        aggregate_id=delivery.id,
        event_type=WEBHOOK_DELIVERY_REQUESTED,
        payload={
            "delivery_id": str(delivery.id),
            "payment_id": str(payment.id),
            "event_id": str(delivery.event_id),
        },
        status=OutboxStatus.PENDING,
        attempts=0,
        next_attempt_at=delivery.created_at,
        locked_until=None,
        locked_by=None,
        last_error=None,
        created_at=delivery.created_at,
        published_at=None,
    )
