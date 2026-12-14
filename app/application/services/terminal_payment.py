from collections.abc import Callable
from uuid import UUID

from app.application.interfaces.clock import Clock
from app.application.interfaces.payment_work import PaymentWork
from app.application.services.create_webhook_delivery import CreateWebhookDeliveryService
from app.domain.entities.payment import Payment
from app.domain.enums.statuses import PaymentStatus
from app.domain.exceptions.payment import InvalidPaymentTransition, PaymentNotFound


class TerminalPaymentService:
    """Shared transaction for ``succeeded`` and ``failed``.

    The payment update and, when a webhook URL is present, the delivery row
    plus its outbox wake-up commit together. A second call for the same
    terminal status returns the stored payment and does not insert another
    delivery.
    """

    def __init__(
        self,
        work_factory: Callable[[], PaymentWork],
        clock: Clock,
        webhook_deliveries: CreateWebhookDeliveryService,
    ) -> None:
        self._work_factory = work_factory
        self._clock = clock
        self._webhook_deliveries = webhook_deliveries

    async def finish(
        self,
        payment_id: UUID,
        *,
        target: PaymentStatus,
        reason: str | None,
    ) -> Payment:
        if target not in (PaymentStatus.SUCCEEDED, PaymentStatus.FAILED):
            raise InvalidPaymentTransition("target status must be succeeded or failed")
        now = self._clock.now()
        async with self._work_factory() as work:
            payment = await work.payments.get(payment_id)
            if payment is None:
                raise PaymentNotFound("payment was not found")
            if payment.status is target:
                return payment
            if target is PaymentStatus.SUCCEEDED:
                updated, _event = payment.succeed(now)
            else:
                if reason is None:
                    raise ValueError("reason is required")
                updated, _event = payment.fail(now, reason=reason)
            changed = await work.payments.mark_terminal(
                payment.id,
                status=target,
                processed_at=now,
            )
            if not changed:
                current = await work.payments.get(payment_id)
                if current is not None and current.status is target:
                    return current
                raise InvalidPaymentTransition(
                    f"payment cannot move from {payment.status.value} to {target.value}"
                )
            if updated.webhook_url is not None:
                await self._webhook_deliveries.schedule(work, updated, reason=reason)
            await work.commit()
            return updated
