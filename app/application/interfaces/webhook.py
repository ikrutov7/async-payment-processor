from typing import Protocol


class WebhookCall:
    """One HTTP attempt. ``error`` is a short code, never a URL or a response body."""

    def __init__(self, *, status_code: int | None = None, error: str | None = None) -> None:
        if status_code is None and error is None:
            raise ValueError("webhook call needs a status or an error")
        if status_code is not None and not 100 <= status_code <= 599:
            raise ValueError("status_code must be an HTTP status")
        if error is not None and (not error.isidentifier() and not _http_code(error)):
            raise ValueError("webhook error must be a short code")
        if error is not None and len(error) > 64:
            raise ValueError("webhook error must be a short code")
        self.status_code = status_code
        self.error = error


def _http_code(error: str) -> bool:
    return error.startswith("http_") and error.removeprefix("http_").isdigit()


class WebhookClient(Protocol):
    """HTTP port for a merchant notification.

    The dispatcher calls it outside the database transaction. Creating a
    delivery row does not call this port. The same ``event_id`` is sent on
    every retry so the merchant can ignore a duplicate.
    """

    async def deliver(self, *, url: str, body: bytes, event_id: str) -> WebhookCall:
        """POST one notification body."""
