from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import structlog
import uvicorn
from fastapi import FastAPI

from app import __version__
from app.api.errors import register_exception_handlers
from app.api.middleware import CrossSiteWriteMiddleware, RequestContextMiddleware
from app.api.v1.dependencies.container import AppState
from app.api.v1.routers import health_router, payments_router
from app.core.config import Settings, get_settings
from app.core.logging import configure_logging
from app.infrastructure.database.session import create_database_engine, create_session_factory


def create_app(settings: Settings | None = None) -> FastAPI:
    """Build the API process.

    The composition root wires infrastructure into application services.
    Routers depend on those services and do not receive a database session.
    """
    resolved = settings or get_settings()
    configure_logging(resolved)
    docs_enabled = resolved.environment != "production"
    container = AppState(settings=resolved)

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        engine = create_database_engine(container.settings)
        container.engine = engine
        container.session_factory = create_session_factory(engine)
        log = structlog.get_logger("app.main")
        log.info("application_started", environment=container.settings.environment)
        try:
            yield
        finally:
            container.session_factory = None
            container.engine = None
            await engine.dispose()
            log.info("application_stopped")

    app = FastAPI(
        title="Payment service",
        version=__version__,
        summary="Accepts payment commands and reports their current state.",
        docs_url="/docs" if docs_enabled else None,
        redoc_url="/redoc" if docs_enabled else None,
        openapi_url="/openapi.json" if docs_enabled else None,
        lifespan=lifespan,
    )
    app.state.container = container
    register_exception_handlers(app)
    app.include_router(health_router)
    app.include_router(payments_router)
    app.add_middleware(CrossSiteWriteMiddleware)
    app.add_middleware(RequestContextMiddleware)
    return app


app = create_app()


def main() -> None:
    settings = get_settings()
    uvicorn.run(app, host=settings.host, port=settings.port, log_config=None)


if __name__ == "__main__":
    main()
