"""Payment consumer process. The API process does not import this module.

The process declares the RabbitMQ topology and consumes ``payments.new``.
FastStream stops on SIGINT and SIGTERM. The database pool closes afterwards.
"""

import asyncio

import structlog

from app.application.services.create_webhook_delivery import CreateWebhookDeliveryService
from app.application.services.process_payment_created import ProcessPaymentCreatedService
from app.core.config import Settings, get_settings
from app.core.logging import configure_logging, redact_secrets
from app.infrastructure.clock import SystemClock
from app.infrastructure.database.session import create_database_engine, create_session_factory
from app.infrastructure.database.unit_of_work import SqlAlchemyUnitOfWork
from app.infrastructure.messaging.rabbitmq.application import build_messaging
from app.infrastructure.messaging.rabbitmq.consumers.processor import PaymentCreatedProcessor
from app.infrastructure.payment_gateway.fake import FakePaymentGateway


def main() -> None:
    settings = get_settings()
    configure_logging(settings)
    try:
        asyncio.run(_run(settings))
    except Exception as exc:
        structlog.get_logger("app.payment").error(
            "payment_consumer_failed",
            error_type=type(exc).__name__,
            error=redact_secrets(str(exc)),
        )
        raise SystemExit(1) from None


async def _run(settings: Settings) -> None:
    engine = create_database_engine(settings)
    session_factory = create_session_factory(engine)
    service = ProcessPaymentCreatedService(
        lambda: SqlAlchemyUnitOfWork(session_factory),
        FakePaymentGateway(),
        SystemClock(),
        CreateWebhookDeliveryService(),
    )
    messaging = build_messaging(settings, PaymentCreatedProcessor(service))
    try:
        await messaging.application.run()
    finally:
        await engine.dispose()
