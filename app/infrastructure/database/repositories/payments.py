from datetime import datetime
from uuid import UUID

from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError

from app.domain.entities.payment import Payment
from app.domain.enums.statuses import PaymentStatus
from app.domain.exceptions.payment import IdempotencyConflict
from app.domain.validation import require_aware
from app.infrastructure.database.models.payment import PaymentModel
from app.infrastructure.database.repositories.base import SqlAlchemyRepository

_IDEMPOTENCY_CONSTRAINT = "uq_payments_api_key_hash_idempotency_key"


class SqlAlchemyPaymentRepository(SqlAlchemyRepository):
    """Payment persistence. Does not commit and does not publish."""

    async def add(self, payment: Payment) -> None:
        self._session.add(_to_model(payment))
        try:
            await self._session.flush()
        except IntegrityError as exc:
            if _idempotency_conflict(exc):
                raise IdempotencyConflict("idempotency key was already used") from exc
            raise

    async def get(self, payment_id: UUID) -> Payment | None:
        model = await self._session.get(PaymentModel, payment_id)
        if model is None:
            return None
        return _to_entity(model)

    async def get_for_update(self, payment_id: UUID) -> Payment | None:
        """Lock the row. A second transaction waits; it does not skip the row."""
        stmt = payment_for_update_statement(payment_id)
        model = (await self._session.execute(stmt)).scalar_one_or_none()
        if model is None:
            return None
        return _to_entity(model)

    async def find_by_idempotency(
        self, *, api_key_hash: str, idempotency_key: str
    ) -> Payment | None:
        stmt = select(PaymentModel).where(
            PaymentModel.api_key_hash == api_key_hash,
            PaymentModel.idempotency_key == idempotency_key,
        )
        model = (await self._session.execute(stmt)).scalar_one_or_none()
        if model is None:
            return None
        return _to_entity(model)

    async def mark_terminal(
        self,
        payment_id: UUID,
        *,
        status: PaymentStatus,
        processed_at: datetime,
    ) -> bool:
        """Move ``pending`` to a terminal status. A second caller updates zero rows."""
        if status not in (PaymentStatus.SUCCEEDED, PaymentStatus.FAILED):
            raise ValueError("terminal status must be succeeded or failed")
        require_aware(processed_at, field="processed_at")
        result = await self._session.execute(
            update(PaymentModel)
            .where(
                PaymentModel.id == payment_id,
                PaymentModel.status == PaymentStatus.PENDING,
            )
            .values(status=status, processed_at=processed_at)
        )
        return result.rowcount == 1


def payment_for_update_statement(payment_id: UUID):
    """``SELECT … FOR UPDATE`` so two consumers cannot both commit one payment."""
    return select(PaymentModel).where(PaymentModel.id == payment_id).with_for_update()


def _idempotency_conflict(exc: IntegrityError) -> bool:
    orig = getattr(exc, "orig", None)
    if getattr(orig, "constraint_name", None) == _IDEMPOTENCY_CONSTRAINT:
        return True
    return _IDEMPOTENCY_CONSTRAINT in str(orig)


def _to_model(payment: Payment) -> PaymentModel:
    return PaymentModel(
        id=payment.id,
        amount=payment.amount,
        currency=payment.currency,
        description=payment.description,
        metadata_json=payment.metadata,
        status=payment.status,
        api_key_hash=payment.api_key_hash,
        idempotency_key=payment.idempotency_key,
        request_hash=payment.request_hash,
        webhook_url=payment.webhook_url,
        created_at=payment.created_at,
        processed_at=payment.processed_at,
    )


def _to_entity(model: PaymentModel) -> Payment:
    return Payment(
        id=model.id,
        amount=model.amount,
        currency=model.currency,
        description=model.description,
        metadata=dict(model.metadata_json),
        status=model.status,
        api_key_hash=model.api_key_hash,
        idempotency_key=model.idempotency_key,
        request_hash=model.request_hash,
        webhook_url=model.webhook_url,
        created_at=model.created_at,
        processed_at=model.processed_at,
    )
