from collections.abc import Callable
from uuid import uuid4

from app.application.dto.payments import CreatePaymentCommand
from app.application.interfaces.clock import Clock
from app.application.interfaces.payment_work import PaymentWork
from app.application.services.messages import processing_requested
from app.domain.entities.payment import Payment
from app.domain.exceptions.payment import IdempotencyConflict
from app.domain.fingerprint import payment_request_hash


class CreatePaymentService:
    """Record a pending payment and its outbox message in one transaction.

    The same API key hash and idempotency key with the same body returns the
    stored payment. A different body raises ``IdempotencyConflict``. A
    concurrent insert loses the race, then this service reads the winner.
    """

    def __init__(self, work_factory: Callable[[], PaymentWork], clock: Clock) -> None:
        self._work_factory = work_factory
        self._clock = clock

    async def execute(self, command: CreatePaymentCommand) -> Payment:
        digest = payment_request_hash(
            amount=command.amount,
            currency=command.currency,
            description=command.description,
            metadata=command.metadata,
            webhook_url=command.webhook_url,
        )
        try:
            return await self._create(command, digest)
        except IdempotencyConflict:
            return await self._replay(command, digest)

    async def _create(self, command: CreatePaymentCommand, digest: str) -> Payment:
        async with self._work_factory() as work:
            existing = await work.payments.find_by_idempotency(
                api_key_hash=command.api_key_hash,
                idempotency_key=command.idempotency_key,
            )
            if existing is not None:
                return _matching_request(existing, digest)
            created_at = self._clock.now()
            payment, event = Payment.create(
                id=uuid4(),
                amount=command.amount,
                currency=command.currency,
                description=command.description,
                metadata=command.metadata,
                api_key_hash=command.api_key_hash,
                idempotency_key=command.idempotency_key,
                request_hash=digest,
                webhook_url=command.webhook_url,
                created_at=created_at,
            )
            await work.payments.add(payment)
            await work.outbox.add(processing_requested(payment, event))
            await work.commit()
            return payment

    async def _replay(self, command: CreatePaymentCommand, digest: str) -> Payment:
        async with self._work_factory() as work:
            existing = await work.payments.find_by_idempotency(
                api_key_hash=command.api_key_hash,
                idempotency_key=command.idempotency_key,
            )
            if existing is None:
                raise IdempotencyConflict("idempotency key was already used")
            return _matching_request(existing, digest)


def _matching_request(existing: Payment, digest: str) -> Payment:
    if existing.request_hash != digest:
        raise IdempotencyConflict("idempotency key was already used with a different request")
    return existing
