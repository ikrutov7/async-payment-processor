from collections.abc import Callable
from datetime import datetime
from uuid import UUID

import structlog

from app.application.interfaces.clock import Clock
from app.application.interfaces.gateway import GatewayOutcome, PaymentGateway
from app.application.interfaces.payment_work import PaymentWork
from app.application.services.create_webhook_delivery import CreateWebhookDeliveryService
from app.domain.entities.payment import Payment
from app.domain.entities.processed_event import ProcessedEvent
from app.domain.enums.statuses import PaymentStatus
from app.domain.exceptions.payment import (
    GatewayUnavailable,
    InvalidPaymentTransition,
    PaymentNotFound,
)
from app.domain.exceptions.processed_event import DuplicateProcessedEvent
from app.domain.validation import require_event_type

_DECLINED = "gateway declined the payment"


class ProcessPaymentCreatedService:
    """Apply one ``payment.created`` delivery.

    The gateway call is outside any database transaction. The inbox row, the
    terminal status, and the webhook task commit together. A second delivery
    of the same ``event_id`` returns the stored payment and does not charge.
    """

    def __init__(
        self,
        work_factory: Callable[[], PaymentWork],
        gateway: PaymentGateway,
        clock: Clock,
        webhook_deliveries: CreateWebhookDeliveryService,
    ) -> None:
        self._work_factory = work_factory
        self._gateway = gateway
        self._clock = clock
        self._webhook_deliveries = webhook_deliveries

    async def execute(self, *, event_id: UUID, payment_id: UUID, event_type: str) -> Payment:
        require_event_type(event_type)
        if await self._event_exists(event_id):
            payment = await self._load(payment_id)
            _log_skipped(event_id, payment, reason="already_processed")
            return payment

        payment = await self._load(payment_id)
        if payment.status is not PaymentStatus.PENDING:
            await self._record(event_id, payment_id, event_type)
            _log_skipped(event_id, payment, reason="already_terminal")
            return payment

        charge = await self._gateway.charge(payment)
        if charge.outcome is GatewayOutcome.SUCCEEDED:
            return await self._apply(event_id, payment_id, event_type, succeeded=True, reason=None)
        if charge.outcome is GatewayOutcome.FAILED:
            reason = charge.failure_reason or _DECLINED
            return await self._apply(
                event_id, payment_id, event_type, succeeded=False, reason=reason
            )
        raise GatewayUnavailable("payment gateway is unavailable")

    async def _event_exists(self, event_id: UUID) -> bool:
        async with self._work_factory() as work:
            return await work.processed_events.get(event_id) is not None

    async def _load(self, payment_id: UUID) -> Payment:
        async with self._work_factory() as work:
            payment = await work.payments.get(payment_id)
            if payment is None:
                raise PaymentNotFound("payment was not found")
            return payment

    async def _record(self, event_id: UUID, payment_id: UUID, event_type: str) -> None:
        try:
            async with self._work_factory() as work:
                await self._insert_event(work, event_id, payment_id, event_type)
                await work.commit()
        except DuplicateProcessedEvent:
            return

    async def _apply(
        self,
        event_id: UUID,
        payment_id: UUID,
        event_type: str,
        *,
        succeeded: bool,
        reason: str | None,
    ) -> Payment:
        now = self._clock.now()
        try:
            async with self._work_factory() as work:
                payment = await work.payments.get_for_update(payment_id)
                if payment is None:
                    raise PaymentNotFound("payment was not found")
                if await work.processed_events.get(event_id) is not None:
                    _log_skipped(event_id, payment, reason="already_processed")
                    return payment
                await self._insert_event(work, event_id, payment_id, event_type)
                if payment.status is not PaymentStatus.PENDING:
                    await work.commit()
                    _log_skipped(event_id, payment, reason="already_terminal")
                    return payment
                updated = _terminal(payment, now, succeeded=succeeded, reason=reason)
                changed = await work.payments.mark_terminal(
                    payment.id,
                    status=updated.status,
                    processed_at=now,
                )
                if not changed:
                    current = await work.payments.get(payment_id)
                    if current is not None and current.status is not PaymentStatus.PENDING:
                        await work.commit()
                        _log_skipped(event_id, current, reason="already_terminal")
                        return current
                    raise InvalidPaymentTransition("payment cannot leave pending")
                if updated.webhook_url is not None:
                    await self._webhook_deliveries.schedule(work, updated, reason=reason)
                await work.commit()
        except DuplicateProcessedEvent:
            payment = await self._load(payment_id)
            _log_skipped(event_id, payment, reason="already_processed")
            return payment
        structlog.get_logger("app.payment").info(
            "payment_effect_committed",
            event_id=str(event_id),
            payment_id=str(payment_id),
            status=updated.status.value,
        )
        return updated

    async def _insert_event(
        self,
        work: PaymentWork,
        event_id: UUID,
        payment_id: UUID,
        event_type: str,
    ) -> None:
        await work.processed_events.add(
            ProcessedEvent(
                event_id=event_id,
                payment_id=payment_id,
                event_type=event_type,
                processed_at=self._clock.now(),
            )
        )


def _terminal(
    payment: Payment,
    processed_at: datetime,
    *,
    succeeded: bool,
    reason: str | None,
) -> Payment:
    if succeeded:
        updated, _event = payment.succeed(processed_at)
        return updated
    if reason is None:
        raise ValueError("reason is required")
    updated, _event = payment.fail(processed_at, reason=reason)
    return updated


def _log_skipped(event_id: UUID, payment: Payment, *, reason: str) -> None:
    structlog.get_logger("app.payment").info(
        "payment_effect_skipped",
        event_id=str(event_id),
        payment_id=str(payment.id),
        status=payment.status.value,
        reason=reason,
    )
