from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from app.domain.enums.statuses import WebhookDeliveryStatus
from app.domain.validation import (
    JsonObject,
    require_attempts,
    require_aware,
    require_http_url,
    require_json_object,
    require_optional_error,
)


@dataclass(frozen=True, slots=True)
class WebhookDelivery:
    """One merchant notification. Retries reuse ``event_id`` and this row."""

    id: UUID
    payment_id: UUID
    event_id: UUID
    webhook_url: str
    payload: JsonObject
    status: WebhookDeliveryStatus
    attempts: int
    next_attempt_at: datetime
    locked_until: datetime | None
    last_error: str | None
    created_at: datetime
    delivered_at: datetime | None

    def __post_init__(self) -> None:
        if not isinstance(self.status, WebhookDeliveryStatus):
            raise TypeError("status must be a WebhookDeliveryStatus")
        object.__setattr__(
            self,
            "webhook_url",
            require_http_url(self.webhook_url, field="webhook_url"),
        )
        object.__setattr__(self, "payload", require_json_object(self.payload, field="payload"))
        object.__setattr__(self, "attempts", require_attempts(self.attempts))
        object.__setattr__(self, "created_at", require_aware(self.created_at, field="created_at"))
        object.__setattr__(
            self,
            "next_attempt_at",
            require_aware(self.next_attempt_at, field="next_attempt_at"),
        )
        object.__setattr__(
            self,
            "last_error",
            require_optional_error(self.last_error, field="last_error"),
        )
        if self.locked_until is not None:
            object.__setattr__(
                self,
                "locked_until",
                require_aware(self.locked_until, field="locked_until"),
            )
        if self.status is WebhookDeliveryStatus.SUCCEEDED:
            if self.delivered_at is None:
                raise ValueError("succeeded delivery requires delivered_at")
            if self.locked_until is not None:
                raise ValueError("succeeded delivery cannot keep a lease")
            object.__setattr__(
                self,
                "delivered_at",
                require_aware(self.delivered_at, field="delivered_at"),
            )
            return
        if self.delivered_at is not None:
            raise ValueError("delivered_at is set only when status is succeeded")
        if self.status is WebhookDeliveryStatus.PENDING and self.locked_until is not None:
            raise ValueError("pending delivery cannot hold a lease")
        if self.status is WebhookDeliveryStatus.PROCESSING and self.locked_until is None:
            raise ValueError("processing delivery requires a lease")
        if self.status is WebhookDeliveryStatus.FAILED and self.locked_until is not None:
            raise ValueError("failed delivery cannot keep a lease")
