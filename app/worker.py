"""Declare the RabbitMQ topology and exit.

The payment processor is not connected yet, so this process does not consume.
Consuming starts when a ``PaymentCreatedHandler`` is passed to ``run_worker``.
The API process does not import this module.
"""

import asyncio

import structlog

from app.core.config import Settings, get_settings
from app.core.logging import configure_logging, redact_secrets
from app.infrastructure.messaging.rabbitmq.application import (
    build_messaging,
    declare_topology,
)
from app.infrastructure.messaging.rabbitmq.broker import create_broker_from_settings
from app.infrastructure.messaging.rabbitmq.consumers.payment import PaymentCreatedHandler


async def declare_topology_and_stop(settings: Settings) -> None:
    broker = create_broker_from_settings(settings)
    await broker.start()
    try:
        await declare_topology(broker)
    finally:
        await broker.stop()


def run_worker(handler: PaymentCreatedHandler) -> None:
    """Run the FastStream consumer until the process is signalled to stop."""
    settings = get_settings()
    configure_logging(settings)
    application = build_messaging(settings, handler).application
    try:
        asyncio.run(application.run())
    except Exception as exc:
        _log_connection_failure(exc)
        raise SystemExit(1) from None


def main() -> None:
    settings = get_settings()
    configure_logging(settings)
    try:
        asyncio.run(declare_topology_and_stop(settings))
    except Exception as exc:
        _log_connection_failure(exc)
        raise SystemExit(1) from None


def _log_connection_failure(exc: BaseException) -> None:
    structlog.get_logger("app.rabbitmq").error(
        "rabbitmq_connect_failed",
        error_type=type(exc).__name__,
        error=redact_secrets(str(exc)),
    )


if __name__ == "__main__":
    main()
