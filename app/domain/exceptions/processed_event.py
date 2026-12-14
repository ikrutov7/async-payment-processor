from app.domain.exceptions.base import DomainError


class DuplicateProcessedEvent(DomainError):
    """``event_id`` is already in the inbox. The caller must not apply it again."""

    code = "duplicate_processed_event"
