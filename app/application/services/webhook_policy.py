"""Decide whether a webhook attempt is done, retried, or closed.

Delivery is at-least-once. A permanent HTTP failure is not retried. A
retryable failure stops after ``max_attempts`` finished attempts.
"""

from datetime import timedelta
from enum import Enum

from app.application.services.publish_outbox import backoff_delay

_RETRYABLE_STATUSES = frozenset({408, 429})
_RETRYABLE_ERRORS = frozenset({"dns_error", "connect_timeout", "read_timeout", "connection_error"})
_PERMANENT_ERRORS = frozenset({"unsafe_webhook_url", "redirect_limit"})


class DeliveryOutcome(Enum):
    DELIVERED = "delivered"
    RETRY = "retry"
    FAILED = "failed"


def classify_attempt(*, status_code: int | None, error: str | None) -> DeliveryOutcome:
    """Map one HTTP result to an outcome before the attempt limit is applied."""
    if error in _PERMANENT_ERRORS:
        return DeliveryOutcome.FAILED
    if error in _RETRYABLE_ERRORS:
        return DeliveryOutcome.RETRY
    if error is not None:
        return DeliveryOutcome.RETRY
    if status_code is None:
        return DeliveryOutcome.RETRY
    if 200 <= status_code <= 299:
        return DeliveryOutcome.DELIVERED
    if status_code in _RETRYABLE_STATUSES:
        return DeliveryOutcome.RETRY
    if 400 <= status_code <= 499:
        return DeliveryOutcome.FAILED
    if 500 <= status_code <= 599:
        return DeliveryOutcome.RETRY
    return DeliveryOutcome.FAILED


def decide_attempt(
    *,
    attempts: int,
    max_attempts: int,
    status_code: int | None,
    error: str | None,
) -> DeliveryOutcome:
    """Apply the attempt cap. ``attempts`` is the count already stored."""
    if max_attempts < 1:
        raise ValueError("max_attempts must be at least 1")
    if attempts < 0:
        raise ValueError("attempts must be at least 0")
    outcome = classify_attempt(status_code=status_code, error=error)
    if outcome is DeliveryOutcome.RETRY and attempts + 1 >= max_attempts:
        return DeliveryOutcome.FAILED
    return outcome


def retry_delay(attempts: int, *, base: timedelta, cap: timedelta) -> timedelta:
    """Wait before the next try. ``attempts`` is the count before this failure is stored."""
    return backoff_delay(attempts, base=base, cap=cap)


def attempt_error(*, status_code: int | None, error: str | None) -> str:
    """A stable ``last_error`` value. Response text is not included."""
    if error is not None:
        return error[:64]
    if status_code is None:
        return "webhook_error"
    return f"http_{status_code}"
