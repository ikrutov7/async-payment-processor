from uuid import UUID

from sqlalchemy.exc import IntegrityError

from app.domain.entities.processed_event import ProcessedEvent
from app.domain.exceptions.processed_event import DuplicateProcessedEvent
from app.infrastructure.database.models.processed_event import ProcessedEventModel
from app.infrastructure.database.repositories.base import SqlAlchemyRepository

_PRIMARY_KEY = "pk_processed_events"


class SqlAlchemyProcessedEventRepository(SqlAlchemyRepository):
    """Inbox persistence. Does not commit."""

    async def get(self, event_id: UUID) -> ProcessedEvent | None:
        model = await self._session.get(ProcessedEventModel, event_id)
        if model is None:
            return None
        return _to_entity(model)

    async def add(self, event: ProcessedEvent) -> None:
        self._session.add(_to_model(event))
        try:
            await self._session.flush()
        except IntegrityError as exc:
            if _duplicate_event(exc):
                raise DuplicateProcessedEvent("event was already processed") from exc
            raise


def _duplicate_event(exc: IntegrityError) -> bool:
    orig = getattr(exc, "orig", None)
    if getattr(orig, "constraint_name", None) == _PRIMARY_KEY:
        return True
    return _PRIMARY_KEY in str(orig)


def _to_model(event: ProcessedEvent) -> ProcessedEventModel:
    return ProcessedEventModel(
        event_id=event.event_id,
        payment_id=event.payment_id,
        event_type=event.event_type,
        processed_at=event.processed_at,
    )


def _to_entity(model: ProcessedEventModel) -> ProcessedEvent:
    return ProcessedEvent(
        event_id=model.event_id,
        payment_id=model.payment_id,
        event_type=model.event_type,
        processed_at=model.processed_at,
    )
