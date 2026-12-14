from dataclasses import dataclass

from fastapi import Request
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.core.config import Settings


@dataclass
class AppState:
    """Objects created by the composition root and stored on the ASGI app."""

    settings: Settings
    engine: AsyncEngine | None = None
    session_factory: async_sessionmaker[AsyncSession] | None = None


def get_app_state(request: Request) -> AppState:
    container = getattr(request.app.state, "container", None)
    if not isinstance(container, AppState):
        raise RuntimeError("application container is not initialized")
    return container
