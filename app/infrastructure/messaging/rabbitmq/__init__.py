"""RabbitMQ adapter backed by FastStream."""

from app.infrastructure.messaging.rabbitmq.broker import broker_lifespan, create_broker

__all__ = ["broker_lifespan", "create_broker"]
