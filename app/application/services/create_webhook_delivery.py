from uuid import uuid4

from app.application.interfaces.payment_work import PaymentWork
from app.application.services.messages import delivery_requested
from app.domain.entities.payment import Payment
from app.domain.entities.webhook_delivery import WebhookDelivery
from app.domain.enums.statuses import PaymentStatus, WebhookDeliveryStatus
from app.domain.events.payment import PAYMENT_FAILED, PAYMENT_SUCCEEDED
from app.domain.exceptions.payment import InvalidPaymentTransition, WebhookUrlMissing


class CreateWebhookDeliveryService:
    """Build a merchant notification inside the caller's transaction.

    This service does not commit and does not send HTTP. The caller commits
    the delivery together with the payment update that caused it. ``reason``
    stays out of the merchant body. The body carries ``event_id`` so the
    merchant can ignore a duplicate delivery.
    """

    async def schedule(
        self,
        work: PaymentWork,
        payment: Payment,
        *,
        reason: str | None,
    ) -> WebhookDelivery:
        if payment.webhook_url is None:
            raise WebhookUrlMissing("payment has no webhook url")
        if payment.status not in (PaymentStatus.SUCCEEDED, PaymentStatus.FAILED):
            raise InvalidPaymentTransition("a webhook is recorded for a terminal payment")
        if payment.processed_at is None:
            raise InvalidPaymentTransition("a terminal payment requires processed_at")
        event_id = uuid4()
        event_type = (
            PAYMENT_SUCCEEDED if payment.status is PaymentStatus.SUCCEEDED else PAYMENT_FAILED
        )
        payload: dict[str, str] = {
            "event_id": str(event_id),
            "event_type": event_type,
            "payment_id": str(payment.id),
            "status": payment.status.value,
            "amount": format(payment.amount, "f"),
            "currency": payment.currency.value,
            "processed_at": payment.processed_at.isoformat(),
        }
        if reason is not None and reason == "":
            raise ValueError("reason must be omitted or non-blank")
        delivery = WebhookDelivery(
            id=uuid4(),
            payment_id=payment.id,
            event_id=event_id,
            webhook_url=payment.webhook_url,
            payload=payload,
            status=WebhookDeliveryStatus.PENDING,
            attempts=0,
            next_attempt_at=payment.processed_at,
            locked_until=None,
            last_error=None,
            created_at=payment.processed_at,
            delivered_at=None,
        )
        await work.webhook_deliveries.add(delivery)
        await work.outbox.add(delivery_requested(delivery, payment))
        return delivery
