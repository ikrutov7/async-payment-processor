from typing import Protocol


class WebhookClient(Protocol):
    """HTTP port for a merchant notification.

    The dispatcher calls it outside the database transaction. Creating a
    delivery row does not call this port.
    """

    async def deliver(self, *, url: str, body: bytes, headers: dict[str, str]) -> None:
        """POST one notification body. Raise when the attempt can be retried."""
