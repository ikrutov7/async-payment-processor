"""Broker publishers.

The outbox relay is the only caller. The API process does not publish.
"""

from app.infrastructure.messaging.rabbitmq.publishers.payment import RabbitPaymentPublisher

__all__ = ["RabbitPaymentPublisher"]
