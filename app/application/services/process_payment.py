from collections.abc import Callable
from uuid import UUID

from app.application.interfaces.gateway import GatewayOutcome, PaymentGateway
from app.application.interfaces.payment_work import PaymentWork
from app.application.services.complete_payment import CompletePaymentService
from app.application.services.fail_payment import FailPaymentService
from app.domain.entities.payment import Payment
from app.domain.enums.statuses import PaymentStatus
from app.domain.exceptions.payment import (
    GatewayUnavailable,
    InvalidPaymentTransition,
    PaymentNotFound,
)


class ProcessPaymentService:
    """Charge the gateway, then complete or fail the payment.

    The read transaction closes before ``PaymentGateway.charge``. The gateway
    call is therefore not held inside PostgreSQL. ``UNAVAILABLE`` leaves the
    payment pending so the caller can retry. A payment that is already
    terminal is returned without another charge.
    """

    def __init__(
        self,
        work_factory: Callable[[], PaymentWork],
        gateway: PaymentGateway,
        complete_payment: CompletePaymentService,
        fail_payment: FailPaymentService,
    ) -> None:
        self._work_factory = work_factory
        self._gateway = gateway
        self._complete_payment = complete_payment
        self._fail_payment = fail_payment

    async def execute(self, payment_id: UUID) -> Payment:
        payment = await self._load(payment_id)
        if payment.status is not PaymentStatus.PENDING:
            return payment
        charge = await self._gateway.charge(payment)
        if charge.outcome is GatewayOutcome.SUCCEEDED:
            return await self._finish(payment_id, succeeded=True, reason=None)
        if charge.outcome is GatewayOutcome.FAILED:
            reason = charge.failure_reason or "gateway declined the payment"
            return await self._finish(payment_id, succeeded=False, reason=reason)
        raise GatewayUnavailable("payment gateway is unavailable")

    async def _load(self, payment_id: UUID) -> Payment:
        async with self._work_factory() as work:
            payment = await work.payments.get(payment_id)
            if payment is None:
                raise PaymentNotFound("payment was not found")
            return payment

    async def _finish(self, payment_id: UUID, *, succeeded: bool, reason: str | None) -> Payment:
        try:
            if succeeded:
                return await self._complete_payment.execute(payment_id)
            assert reason is not None
            return await self._fail_payment.execute(payment_id, reason=reason)
        except InvalidPaymentTransition:
            current = await self._load(payment_id)
            if current.status is PaymentStatus.PENDING:
                raise
            return current
