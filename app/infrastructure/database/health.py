from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


class SqlAlchemyDatabaseProbe:
    """Readiness probe that opens one short session and runs ``SELECT 1``."""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def ping(self) -> None:
        async with self._session_factory() as session:
            result = await session.scalar(text("SELECT 1"))
        if result != 1:
            raise RuntimeError("database probe returned an unexpected result")
