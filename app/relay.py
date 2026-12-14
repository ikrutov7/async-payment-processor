"""Outbox publisher process. The API process does not import this module.

The process declares the RabbitMQ topology, then claims outbox rows and
publishes them. SIGINT and SIGTERM finish the current batch and disconnect.
"""

import asyncio
import os
import signal
from datetime import timedelta
from uuid import uuid4

import structlog

from app.application.services.publish_outbox import OutboxPublisher, OutboxRelay
from app.core.config import Settings, get_settings
from app.core.logging import configure_logging, redact_secrets
from app.domain.events.payment import PAYMENT_PROCESSING_REQUESTED
from app.infrastructure.clock import SystemClock
from app.infrastructure.database.session import create_database_engine, create_session_factory
from app.infrastructure.database.unit_of_work import SqlAlchemyUnitOfWork
from app.infrastructure.messaging.rabbitmq.application import declare_topology
from app.infrastructure.messaging.rabbitmq.broker import create_broker_from_settings
from app.infrastructure.messaging.rabbitmq.publishers.payment import RabbitPaymentPublisher


def main() -> None:
    settings = get_settings()
    configure_logging(settings)
    try:
        asyncio.run(_run(settings))
    except Exception as exc:
        structlog.get_logger("app.outbox").error(
            "outbox_relay_failed",
            error_type=type(exc).__name__,
            error=redact_secrets(str(exc)),
        )
        raise SystemExit(1) from None


async def _run(settings: Settings) -> None:
    engine = create_database_engine(settings)
    session_factory = create_session_factory(engine)
    broker = create_broker_from_settings(settings)
    stop = asyncio.Event()
    _install_stop(stop)
    try:
        await broker.start()
        try:
            await declare_topology(broker)
            publisher = RabbitPaymentPublisher(
                broker,
                timeout_seconds=settings.rabbitmq_publish_timeout_seconds,
            )
            service = OutboxPublisher(
                lambda: SqlAlchemyUnitOfWork(session_factory),
                publisher,
                SystemClock(),
                worker_id=_worker_id(),
                batch_size=settings.outbox_batch_size,
                lease=timedelta(seconds=settings.outbox_lease_seconds),
                backoff_base=timedelta(seconds=settings.outbox_backoff_base_seconds),
                backoff_cap=timedelta(seconds=settings.outbox_backoff_cap_seconds),
                event_types=(PAYMENT_PROCESSING_REQUESTED,),
            )
            await OutboxRelay(
                service,
                poll_interval=timedelta(seconds=settings.outbox_poll_interval_seconds),
            ).run(stop)
        finally:
            await broker.stop()
    finally:
        await engine.dispose()


def _worker_id() -> str:
    return f"relay-{os.getpid()}-{uuid4().hex[:8]}"


def _install_stop(stop: asyncio.Event) -> None:
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)


if __name__ == "__main__":
    main()
