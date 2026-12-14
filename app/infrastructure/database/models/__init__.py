"""ORM model registry.

Import each model module here so Alembic loads it onto ``Base.metadata``.
"""

from app.infrastructure.database.base import Base
from app.infrastructure.database.models.outbox import OutboxModel
from app.infrastructure.database.models.payment import PaymentModel
from app.infrastructure.database.models.processed_event import ProcessedEventModel
from app.infrastructure.database.models.webhook_delivery import WebhookDeliveryModel

__all__ = ["Base", "OutboxModel", "PaymentModel", "ProcessedEventModel", "WebhookDeliveryModel"]
