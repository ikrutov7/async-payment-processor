from datetime import datetime, timedelta
from uuid import UUID

from sqlalchemy import func, or_, select, update
from sqlalchemy.sql import Select

from app.domain.entities.webhook_delivery import WebhookDelivery
from app.domain.enums.statuses import WebhookDeliveryStatus
from app.domain.validation import require_aware
from app.infrastructure.database.models.webhook_delivery import WebhookDeliveryModel
from app.infrastructure.database.repositories.base import SqlAlchemyRepository
from app.infrastructure.database.repositories.claims import trim_error, validate_claim


def webhook_claim_statement(*, now: datetime, limit: int) -> Select[tuple[WebhookDeliveryModel]]:
    return (
        select(WebhookDeliveryModel)
        .where(
            or_(
                (WebhookDeliveryModel.status == WebhookDeliveryStatus.PENDING)
                & (WebhookDeliveryModel.next_attempt_at <= now),
                (WebhookDeliveryModel.status == WebhookDeliveryStatus.PROCESSING)
                & (WebhookDeliveryModel.locked_until < now),
            )
        )
        .order_by(
            WebhookDeliveryModel.next_attempt_at,
            WebhookDeliveryModel.created_at,
            WebhookDeliveryModel.id,
        )
        .limit(limit)
        .with_for_update(skip_locked=True)
    )


class SqlAlchemyWebhookDeliveryRepository(SqlAlchemyRepository):
    """Webhook delivery persistence.

    The table has no ``locked_by``. Completion matches the exact ``locked_until``
    written by the claim, so a worker whose lease was replaced updates nothing.
    """

    async def add(self, delivery: WebhookDelivery) -> None:
        self._session.add(_to_model(delivery))
        await self._session.flush()

    async def get(self, delivery_id: UUID) -> WebhookDelivery | None:
        model = await self._session.get(WebhookDeliveryModel, delivery_id)
        if model is None:
            return None
        return _to_entity(model)

    async def find_by_event_id(self, event_id: UUID) -> WebhookDelivery | None:
        stmt = select(WebhookDeliveryModel).where(WebhookDeliveryModel.event_id == event_id)
        model = (await self._session.execute(stmt)).scalar_one_or_none()
        if model is None:
            return None
        return _to_entity(model)

    async def claim_due(
        self,
        *,
        now: datetime,
        lease: timedelta,
        limit: int = 50,
    ) -> list[WebhookDelivery]:
        validate_claim(worker_id=None, now=now, lease=lease, limit=limit)
        if limit == 0:
            return []
        stmt = webhook_claim_statement(now=now, limit=limit)
        models = list((await self._session.execute(stmt)).scalars().all())
        lease_until = now + lease
        for model in models:
            model.status = WebhookDeliveryStatus.PROCESSING
            model.locked_until = lease_until
        if models:
            await self._session.flush()
        return [_to_entity(model) for model in models]

    async def mark_delivered(
        self,
        delivery_id: UUID,
        *,
        locked_until: datetime,
        delivered_at: datetime,
    ) -> bool:
        require_aware(locked_until, field="locked_until")
        require_aware(delivered_at, field="delivered_at")
        result = await self._session.execute(
            update(WebhookDeliveryModel)
            .where(
                WebhookDeliveryModel.id == delivery_id,
                WebhookDeliveryModel.status == WebhookDeliveryStatus.PROCESSING,
                WebhookDeliveryModel.locked_until == locked_until,
            )
            .values(
                status=WebhookDeliveryStatus.SUCCEEDED,
                delivered_at=delivered_at,
                locked_until=None,
                last_error=None,
                attempts=func.least(WebhookDeliveryModel.attempts + 1, 100),
            )
        )
        return result.rowcount == 1

    async def reschedule(
        self,
        delivery_id: UUID,
        *,
        locked_until: datetime,
        next_attempt_at: datetime,
        last_error: str,
    ) -> bool:
        require_aware(locked_until, field="locked_until")
        require_aware(next_attempt_at, field="next_attempt_at")
        result = await self._session.execute(
            update(WebhookDeliveryModel)
            .where(
                WebhookDeliveryModel.id == delivery_id,
                WebhookDeliveryModel.status == WebhookDeliveryStatus.PROCESSING,
                WebhookDeliveryModel.locked_until == locked_until,
            )
            .values(
                status=WebhookDeliveryStatus.PENDING,
                attempts=func.least(WebhookDeliveryModel.attempts + 1, 100),
                next_attempt_at=next_attempt_at,
                last_error=trim_error(last_error),
                locked_until=None,
            )
        )
        return result.rowcount == 1

    async def mark_failed(
        self,
        delivery_id: UUID,
        *,
        locked_until: datetime,
        last_error: str,
    ) -> bool:
        require_aware(locked_until, field="locked_until")
        result = await self._session.execute(
            update(WebhookDeliveryModel)
            .where(
                WebhookDeliveryModel.id == delivery_id,
                WebhookDeliveryModel.status == WebhookDeliveryStatus.PROCESSING,
                WebhookDeliveryModel.locked_until == locked_until,
            )
            .values(
                status=WebhookDeliveryStatus.FAILED,
                attempts=func.least(WebhookDeliveryModel.attempts + 1, 100),
                last_error=trim_error(last_error),
                locked_until=None,
            )
        )
        return result.rowcount == 1


def _to_model(delivery: WebhookDelivery) -> WebhookDeliveryModel:
    return WebhookDeliveryModel(
        id=delivery.id,
        payment_id=delivery.payment_id,
        event_id=delivery.event_id,
        webhook_url=delivery.webhook_url,
        payload=delivery.payload,
        status=delivery.status,
        attempts=delivery.attempts,
        next_attempt_at=delivery.next_attempt_at,
        locked_until=delivery.locked_until,
        last_error=delivery.last_error,
        created_at=delivery.created_at,
        delivered_at=delivery.delivered_at,
    )


def _to_entity(model: WebhookDeliveryModel) -> WebhookDelivery:
    return WebhookDelivery(
        id=model.id,
        payment_id=model.payment_id,
        event_id=model.event_id,
        webhook_url=model.webhook_url,
        payload=dict(model.payload),
        status=model.status,
        attempts=model.attempts,
        next_attempt_at=model.next_attempt_at,
        locked_until=model.locked_until,
        last_error=model.last_error,
        created_at=model.created_at,
        delivered_at=model.delivered_at,
    )
