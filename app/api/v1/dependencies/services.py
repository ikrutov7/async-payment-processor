from collections.abc import Callable

from fastapi import Request

from app.api.v1.dependencies.container import get_app_state
from app.application.interfaces.database import DatabaseProbe
from app.application.interfaces.payment_work import PaymentWork
from app.application.services.create_payment import CreatePaymentService
from app.application.services.get_payment import GetPaymentService
from app.application.services.readiness import ReadinessService
from app.infrastructure.clock import SystemClock
from app.infrastructure.database.health import SqlAlchemyDatabaseProbe
from app.infrastructure.database.unit_of_work import SqlAlchemyUnitOfWork


def _work_factory(request: Request) -> Callable[[], PaymentWork]:
    session_factory = get_app_state(request).session_factory
    if session_factory is None:
        raise RuntimeError("database session factory is not initialized")

    def factory() -> PaymentWork:
        return SqlAlchemyUnitOfWork(session_factory)

    return factory


def get_create_payment_service(request: Request) -> CreatePaymentService:
    return CreatePaymentService(_work_factory(request), SystemClock())


def get_payment_reader(request: Request) -> GetPaymentService:
    return GetPaymentService(_work_factory(request))


def get_readiness_service(request: Request) -> ReadinessService:
    session_factory = get_app_state(request).session_factory
    if session_factory is None:
        raise RuntimeError("database session factory is not initialized")
    probe: DatabaseProbe = SqlAlchemyDatabaseProbe(session_factory)
    return ReadinessService(probe)
