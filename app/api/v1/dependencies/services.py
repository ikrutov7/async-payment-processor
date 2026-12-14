from fastapi import Request

from app.api.v1.dependencies.container import get_app_state
from app.application.interfaces.database import DatabaseProbe
from app.application.services.readiness import ReadinessService
from app.infrastructure.database.health import SqlAlchemyDatabaseProbe


def get_readiness_service(request: Request) -> ReadinessService:
    session_factory = get_app_state(request).session_factory
    if session_factory is None:
        raise RuntimeError("database session factory is not initialized")
    probe: DatabaseProbe = SqlAlchemyDatabaseProbe(session_factory)
    return ReadinessService(probe)
