from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from app.core.config import Settings


def create_database_engine(settings: Settings) -> AsyncEngine:
    """Create an async engine. The first connection happens on checkout, not here."""
    return create_async_engine(
        settings.database_url,
        pool_pre_ping=True,
        pool_size=settings.db_pool_size,
        max_overflow=settings.db_max_overflow,
        connect_args={"timeout": settings.db_connect_timeout_seconds},
    )


def create_session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    """Build a session factory.

    Sessions are created by a unit of work or a short-lived probe. There is no
    process-global session. ``expire_on_commit`` is disabled so loaded objects
    remain readable after the unit of work commits and before the session closes.
    """
    return async_sessionmaker(engine, expire_on_commit=False, autoflush=False)
