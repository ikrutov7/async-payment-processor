from collections.abc import Callable
from uuid import UUID

from app.application.interfaces.payment_work import PaymentWork
from app.domain.entities.payment import Payment
from app.domain.exceptions.payment import PaymentNotFound
from app.domain.validation import require_sha256


class GetPaymentService:
    """Read one payment for the client that created it.

    The transaction is read-only: the service does not commit. A payment that
    belongs to another API key is reported as missing.
    """

    def __init__(self, work_factory: Callable[[], PaymentWork]) -> None:
        self._work_factory = work_factory

    async def execute(self, payment_id: UUID, *, api_key_hash: str) -> Payment:
        require_sha256(api_key_hash, field="api_key_hash")
        async with self._work_factory() as work:
            payment = await work.payments.get(payment_id)
            if payment is None or payment.api_key_hash != api_key_hash:
                raise PaymentNotFound("payment was not found")
            return payment
