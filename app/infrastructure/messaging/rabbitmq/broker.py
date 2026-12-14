import logging
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager

import structlog
from faststream import AckPolicy
from faststream.rabbit import Channel, RabbitBroker

from app.core.config import Settings
from app.core.logging import redact_secrets

_LOG_EXTRA_KEYS = ("queue", "exchange", "message_id")


class RedactingLogger:
    """FastStream log sink. Service lines are structured and URL userinfo is removed."""

    def log(
        self,
        level: int,
        msg: object,
        /,
        *,
        exc_info: object = None,
        extra: Mapping[str, object] | None = None,
    ) -> None:
        fields: dict[str, object] = {"detail": redact_secrets(str(msg))}
        if isinstance(exc_info, BaseException):
            fields["error_type"] = type(exc_info).__name__
        if extra:
            for key in _LOG_EXTRA_KEYS:
                if key in extra:
                    fields[key] = extra[key]
        structlog.get_logger("faststream.rabbit").log(level, "rabbitmq_client", **fields)


def _on_reconnected(*_args: object) -> None:
    structlog.get_logger("app.rabbitmq").warning("rabbitmq_reconnected")


def _on_close(*args: object) -> None:
    exception = args[1] if len(args) > 1 else None
    log = structlog.get_logger("app.rabbitmq")
    if isinstance(exception, BaseException):
        log.warning(
            "rabbitmq_connection_closed",
            error_type=type(exception).__name__,
            error=redact_secrets(str(exception)),
        )
        return
    log.info("rabbitmq_connection_closed")


def payment_channel(*, prefetch_count: int) -> Channel:
    """Manual ack uses this prefetch. Publisher confirms stay on."""
    return Channel(
        prefetch_count=prefetch_count,
        publisher_confirms=True,
        on_return_raises=True,
    )


def create_broker(
    rabbitmq_url: str,
    *,
    prefetch_count: int = 16,
    reconnect_interval_seconds: float = 5.0,
) -> RabbitBroker:
    """Build a broker. Connecting is a separate ``start`` call.

    FastStream 0.7 connects with aio-pika's robust connection and restores
    queues declared with ``robust=True`` after reconnect. The API process does
    not call this. The URL can contain a password, so callers must not log the
    broker object.
    """
    return RabbitBroker(
        rabbitmq_url,
        graceful_timeout=30.0,
        reconnect_interval=reconnect_interval_seconds,
        fail_fast=True,
        app_id="payment-service",
        ack_policy=AckPolicy.MANUAL,
        default_channel=payment_channel(prefetch_count=prefetch_count),
        logger=RedactingLogger(),
        log_level=logging.INFO,
        on_reconnected=[_on_reconnected],
        on_close=[_on_close],
    )


def create_broker_from_settings(settings: Settings) -> RabbitBroker:
    return create_broker(
        settings.rabbitmq_url,
        prefetch_count=settings.rabbitmq_prefetch_count,
        reconnect_interval_seconds=settings.rabbitmq_reconnect_interval_seconds,
    )


@asynccontextmanager
async def broker_lifespan(rabbitmq_url: str) -> AsyncIterator[RabbitBroker]:
    """Connect on enter and stop on exit, including cancellation."""
    broker = create_broker(rabbitmq_url)
    await broker.start()
    try:
        yield broker
    finally:
        await broker.stop()
