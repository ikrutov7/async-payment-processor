from collections.abc import Sequence
from datetime import datetime, timedelta
from uuid import UUID

from sqlalchemy import func, or_, select, update
from sqlalchemy.sql import Select, Update

from app.domain.entities.outbox import OutboxMessage
from app.domain.enums.statuses import OutboxStatus
from app.domain.validation import require_aware
from app.infrastructure.database.models.outbox import OutboxModel
from app.infrastructure.database.repositories.base import SqlAlchemyRepository
from app.infrastructure.database.repositories.claims import trim_error, validate_claim


def outbox_claim_statement(
    *,
    now: datetime,
    limit: int,
    event_types: Sequence[str] | None = None,
) -> Select[tuple[OutboxModel]]:
    """Due rows, locked so concurrent publishers skip them.

    Pending rows are due at ``next_attempt_at``. Processing rows are due when
    ``locked_until`` has passed, which is how a restarted publisher recovers a
    lease. ``attempts`` is not changed here.
    """
    due = or_(
        (OutboxModel.status == OutboxStatus.PENDING) & (OutboxModel.next_attempt_at <= now),
        (OutboxModel.status == OutboxStatus.PROCESSING) & (OutboxModel.locked_until < now),
    )
    stmt = select(OutboxModel).where(due)
    if event_types is not None:
        stmt = stmt.where(OutboxModel.event_type.in_(tuple(event_types)))
    return (
        stmt.order_by(OutboxModel.next_attempt_at, OutboxModel.created_at, OutboxModel.id)
        .limit(limit)
        .with_for_update(skip_locked=True)
    )


def outbox_mark_published_statement(
    message_id: UUID,
    *,
    worker_id: str,
    published_at: datetime,
) -> Update:
    """Finish the lease only while this worker still owns the processing row."""
    return (
        update(OutboxModel)
        .where(
            OutboxModel.id == message_id,
            OutboxModel.status == OutboxStatus.PROCESSING,
            OutboxModel.locked_by == worker_id,
        )
        .values(
            status=OutboxStatus.PUBLISHED,
            published_at=published_at,
            locked_by=None,
            locked_until=None,
        )
    )


def outbox_reschedule_statement(
    message_id: UUID,
    *,
    worker_id: str,
    next_attempt_at: datetime,
    last_error: str,
) -> Update:
    """Return the row to pending, release the lease, and count one finished attempt."""
    return (
        update(OutboxModel)
        .where(
            OutboxModel.id == message_id,
            OutboxModel.status == OutboxStatus.PROCESSING,
            OutboxModel.locked_by == worker_id,
        )
        .values(
            status=OutboxStatus.PENDING,
            attempts=func.least(OutboxModel.attempts + 1, 100),
            next_attempt_at=next_attempt_at,
            last_error=last_error,
            locked_by=None,
            locked_until=None,
        )
    )


class SqlAlchemyOutboxRepository(SqlAlchemyRepository):
    """Outbox persistence. The broker publish stays outside this class and outside the lock."""

    async def add(self, message: OutboxMessage) -> None:
        self._session.add(_to_model(message))
        await self._session.flush()

    async def get(self, message_id: UUID) -> OutboxMessage | None:
        model = await self._session.get(OutboxModel, message_id)
        if model is None:
            return None
        return _to_entity(model)

    async def claim_due(
        self,
        *,
        worker_id: str,
        now: datetime,
        lease: timedelta,
        limit: int = 50,
        event_types: tuple[str, ...] | None = None,
    ) -> list[OutboxMessage]:
        """Lock due rows and hold them until ``now + lease``.

        ``attempts`` does not increase here. A crash before commit leaves the row
        pending. A crash after commit is recovered when ``locked_until`` passes:
        the next claim selects that processing row again.
        """
        validate_claim(worker_id=worker_id, now=now, lease=lease, limit=limit)
        if limit == 0 or event_types == ():
            return []
        stmt = outbox_claim_statement(now=now, limit=limit, event_types=event_types)
        models = list((await self._session.execute(stmt)).scalars().all())
        lease_until = now + lease
        for model in models:
            model.status = OutboxStatus.PROCESSING
            model.locked_by = worker_id
            model.locked_until = lease_until
        if models:
            await self._session.flush()
        return [_to_entity(model) for model in models]

    async def mark_published(
        self, message_id: UUID, *, worker_id: str, published_at: datetime
    ) -> bool:
        """Finish a lease this worker still owns. A stolen lease updates nothing."""
        require_aware(published_at, field="published_at")
        validate_claim(
            worker_id=worker_id,
            now=published_at,
            lease=timedelta(seconds=1),
            limit=1,
        )
        result = await self._session.execute(
            outbox_mark_published_statement(
                message_id,
                worker_id=worker_id,
                published_at=published_at,
            )
        )
        return result.rowcount == 1

    async def reschedule(
        self,
        message_id: UUID,
        *,
        worker_id: str,
        next_attempt_at: datetime,
        last_error: str,
    ) -> bool:
        """Return the row to ``pending`` and count one finished attempt."""
        require_aware(next_attempt_at, field="next_attempt_at")
        result = await self._session.execute(
            outbox_reschedule_statement(
                message_id,
                worker_id=worker_id,
                next_attempt_at=next_attempt_at,
                last_error=trim_error(last_error),
            )
        )
        return result.rowcount == 1


def _to_model(message: OutboxMessage) -> OutboxModel:
    return OutboxModel(
        id=message.id,
        aggregate_id=message.aggregate_id,
        event_type=message.event_type,
        payload=message.payload,
        status=message.status,
        attempts=message.attempts,
        next_attempt_at=message.next_attempt_at,
        locked_until=message.locked_until,
        locked_by=message.locked_by,
        last_error=message.last_error,
        created_at=message.created_at,
        published_at=message.published_at,
    )


def _to_entity(model: OutboxModel) -> OutboxMessage:
    return OutboxMessage(
        id=model.id,
        aggregate_id=model.aggregate_id,
        event_type=model.event_type,
        payload=dict(model.payload),
        status=model.status,
        attempts=model.attempts,
        next_attempt_at=model.next_attempt_at,
        locked_until=model.locked_until,
        locked_by=model.locked_by,
        last_error=model.last_error,
        created_at=model.created_at,
        published_at=model.published_at,
    )
