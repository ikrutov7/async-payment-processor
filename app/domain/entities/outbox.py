from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from app.domain.enums.statuses import OutboxStatus
from app.domain.validation import (
    JsonObject,
    require_attempts,
    require_aware,
    require_event_type,
    require_json_object,
    require_optional_error,
)


@dataclass(frozen=True, slots=True)
class OutboxMessage:
    """One durable event waiting for, or finished with, the broker.

    ``aggregate_id`` is not a foreign key: the same table later carries
    webhook wake-ups whose aggregate is a delivery, not a payment.
    """

    id: UUID
    aggregate_id: UUID
    event_type: str
    payload: JsonObject
    status: OutboxStatus
    attempts: int
    next_attempt_at: datetime
    locked_until: datetime | None
    locked_by: str | None
    last_error: str | None
    created_at: datetime
    published_at: datetime | None

    def __post_init__(self) -> None:
        if not isinstance(self.status, OutboxStatus):
            raise TypeError("status must be an OutboxStatus")
        object.__setattr__(self, "event_type", require_event_type(self.event_type))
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
        _require_lock_pair(self.locked_by, self.locked_until)
        if self.locked_until is not None:
            object.__setattr__(
                self,
                "locked_until",
                require_aware(self.locked_until, field="locked_until"),
            )
        if self.status is OutboxStatus.PUBLISHED:
            if self.published_at is None:
                raise ValueError("published outbox message requires published_at")
            if self.locked_by is not None:
                raise ValueError("published outbox message cannot keep a lease")
            object.__setattr__(
                self,
                "published_at",
                require_aware(self.published_at, field="published_at"),
            )
            return
        if self.published_at is not None:
            raise ValueError("published_at is set only when status is published")
        if self.status is OutboxStatus.PENDING and self.locked_by is not None:
            raise ValueError("pending outbox message cannot hold a lease")
        if self.status is OutboxStatus.PROCESSING and self.locked_by is None:
            raise ValueError("processing outbox message requires a lease")


def _require_lock_pair(locked_by: str | None, locked_until: datetime | None) -> None:
    if (locked_by is None) != (locked_until is None):
        raise ValueError("locked_by and locked_until must be set together")
    if locked_by is not None and (not isinstance(locked_by, str) or not locked_by.strip()):
        raise ValueError("locked_by must be a non-blank string")
    if locked_by is not None and len(locked_by) > 128:
        raise ValueError("locked_by must be at most 128 characters")
