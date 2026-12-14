from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from faststream.rabbit import RabbitBroker


def create_broker(rabbitmq_url: str) -> RabbitBroker:
    """Build a broker. Connecting is a separate ``start`` call.

    The API process does not call this. The relay and consumers will. The URL
    can contain a password, so callers must not log the broker object.
    """
    return RabbitBroker(rabbitmq_url, graceful_timeout=30.0)


@asynccontextmanager
async def broker_lifespan(rabbitmq_url: str) -> AsyncIterator[RabbitBroker]:
    """Connect on enter and stop on exit, including cancellation."""
    broker = create_broker(rabbitmq_url)
    await broker.start()
    try:
        yield broker
    finally:
        await broker.stop()
