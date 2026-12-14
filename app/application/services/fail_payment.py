from collections.abc import Callable
from uuid import UUID

from app.application.interfaces.clock import Clock
from app.application.interfaces.payment_work import PaymentWork
from app.application.services.create_webhook_delivery import CreateWebhookDeliveryService
from app.application.services.terminal_payment import TerminalPaymentService
from app.domain.entities.payment import Payment
from app.domain.enums.statuses import PaymentStatus


class FailPaymentService:
    """Mark a pending payment failed."""

    def __init__(
        self,
        work_factory: Callable[[], PaymentWork],
        clock: Clock,
        webhook_deliveries: CreateWebhookDeliveryService,
    ) -> None:
        self._terminal = TerminalPaymentService(work_factory, clock, webhook_deliveries)

    async def execute(self, payment_id: UUID, *, reason: str) -> Payment:
        return await self._terminal.finish(
            payment_id,
            target=PaymentStatus.FAILED,
            reason=reason,
        )
