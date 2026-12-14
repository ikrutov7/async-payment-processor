from typing import Protocol
from uuid import UUID

from app.domain.validation import JsonObject


class MessagePublisher(Protocol):
    """Broker port. The relay calls it after the outbox transaction has committed.

    Payment use cases write an outbox row. They do not call this port.
    """

    async def publish(self, *, message_id: UUID, routing_key: str, payload: JsonObject) -> None:
        """Publish one message and wait for broker confirmation."""
