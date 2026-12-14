from types import TracebackType

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.infrastructure.database.repositories.outbox import SqlAlchemyOutboxRepository
from app.infrastructure.database.repositories.payments import SqlAlchemyPaymentRepository
from app.infrastructure.database.repositories.processed_events import (
    SqlAlchemyProcessedEventRepository,
)
from app.infrastructure.database.repositories.webhook_deliveries import (
    SqlAlchemyWebhookDeliveryRepository,
)


class SqlAlchemyUnitOfWork:
    """One async session and one transaction for a use case.

    The session is available only inside the context. Repositories receive it
    from this object. They do not commit, and they do not open their own sessions.
    """

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory
        self._session: AsyncSession | None = None
        self.payments: SqlAlchemyPaymentRepository | None = None
        self.outbox: SqlAlchemyOutboxRepository | None = None
        self.webhook_deliveries: SqlAlchemyWebhookDeliveryRepository | None = None
        self.processed_events: SqlAlchemyProcessedEventRepository | None = None

    @property
    def session(self) -> AsyncSession:
        if self._session is None:
            raise RuntimeError("unit of work is not active")
        return self._session

    async def __aenter__(self) -> "SqlAlchemyUnitOfWork":
        self._session = self._session_factory()
        self.payments = SqlAlchemyPaymentRepository(self._session)
        self.outbox = SqlAlchemyOutboxRepository(self._session)
        self.webhook_deliveries = SqlAlchemyWebhookDeliveryRepository(self._session)
        self.processed_events = SqlAlchemyProcessedEventRepository(self._session)
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        session = self._session
        self._session = None
        self.payments = None
        self.outbox = None
        self.webhook_deliveries = None
        self.processed_events = None
        if session is None:
            return
        try:
            if exc_type is not None and session.in_transaction():
                await session.rollback()
        finally:
            await session.close()

    async def commit(self) -> None:
        await self.session.commit()

    async def rollback(self) -> None:
        await self.session.rollback()
