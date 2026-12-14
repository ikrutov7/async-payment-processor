from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from app.domain.validation import require_aware, require_event_type


@dataclass(frozen=True, slots=True)
class ProcessedEvent:
    """A broker event whose business effect has already been committed.

    ``event_id`` is the inbox key. The row is inserted in the same transaction
    as the payment update it records, so a retry cannot apply that effect twice.
    """

    event_id: UUID
    payment_id: UUID
    event_type: str
    processed_at: datetime

    def __post_init__(self) -> None:
        object.__setattr__(self, "event_type", require_event_type(self.event_type))
        object.__setattr__(
            self, "processed_at", require_aware(self.processed_at, field="processed_at")
        )
