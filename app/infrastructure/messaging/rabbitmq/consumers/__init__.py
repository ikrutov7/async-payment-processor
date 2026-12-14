"""Broker consumers.

The payment processor subscribes here. It runs in a worker process, not in the API.
"""

from app.infrastructure.messaging.rabbitmq.consumers.payment import (
    PaymentConsumer,
    PaymentCreatedHandler,
    register_payment_consumer,
)

__all__ = ["PaymentConsumer", "PaymentCreatedHandler", "register_payment_consumer"]
