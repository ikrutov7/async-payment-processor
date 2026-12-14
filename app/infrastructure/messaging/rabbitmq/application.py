"""FastStream application for the payment consumer. The API process does not start it."""

from dataclasses import dataclass
from datetime import timedelta

import structlog
from faststream import FastStream
from faststream.rabbit import RabbitBroker

from app.core.config import Settings
from app.infrastructure.messaging.rabbitmq.broker import create_broker_from_settings
from app.infrastructure.messaging.rabbitmq.consumers.payment import (
    PaymentConsumer,
    PaymentCreatedHandler,
    register_payment_consumer,
)
from app.infrastructure.messaging.rabbitmq.publishers.payment import RabbitPaymentPublisher
from app.infrastructure.messaging.rabbitmq.topology import BINDINGS, EXCHANGES


@dataclass(frozen=True, slots=True)
class PaymentMessaging:
    broker: RabbitBroker
    application: FastStream
    publisher: RabbitPaymentPublisher
    consumer: PaymentConsumer


def build_messaging(settings: Settings, handler: PaymentCreatedHandler) -> PaymentMessaging:
    """Register the consumer. ``start`` is still required before any network I/O."""
    broker = create_broker_from_settings(settings)
    publisher = RabbitPaymentPublisher(
        broker,
        timeout_seconds=settings.rabbitmq_publish_timeout_seconds,
    )
    consumer = PaymentConsumer(
        publisher,
        handler,
        max_attempts=settings.rabbitmq_max_attempts,
        retry_base=timedelta(seconds=settings.rabbitmq_retry_base_seconds),
        retry_cap=timedelta(seconds=settings.rabbitmq_retry_cap_seconds),
    )
    register_payment_consumer(broker, consumer)

    async def declare_after_connect() -> None:
        await declare_topology(broker)

    application = FastStream(broker, after_startup=(declare_after_connect,))
    return PaymentMessaging(
        broker=broker,
        application=application,
        publisher=publisher,
        consumer=consumer,
    )


async def declare_topology(broker: RabbitBroker) -> None:
    """Declare durable exchanges, queues, and bindings. Safe to call again."""
    declared = {exchange.name: await broker.declare_exchange(exchange) for exchange in EXCHANGES}
    for binding in BINDINGS:
        queue = await broker.declare_queue(binding.queue)
        await queue.bind(
            declared[binding.exchange.name],
            routing_key=binding.routing_key,
            robust=True,
        )
    structlog.get_logger("app.rabbitmq").info(
        "rabbitmq_topology_declared",
        exchanges=[exchange.name for exchange in EXCHANGES],
        queues=[binding.queue.name for binding in BINDINGS],
    )
