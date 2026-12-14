"""Finite retry decisions. Nothing in this module requeues a message."""

from collections.abc import Mapping
from datetime import timedelta
from enum import Enum
from typing import Any

from app.infrastructure.messaging.rabbitmq.topology import RETRY_DELAYS_SECONDS

ATTEMPT_HEADER = "x-attempt"
FAILURE_REASON_HEADER = "x-failure-reason"


class Disposition(Enum):
    ACK = "ack"
    RETRY = "retry"
    DEAD = "dead"


class PoisonMessage(Exception):
    """The message cannot be processed. It goes to the DLQ without a retry."""

    def __init__(self, reason: str) -> None:
        self.reason = reason
        super().__init__(reason)


def attempt_from_headers(headers: Mapping[str, Any] | None) -> int:
    if not headers:
        return 0
    raw = headers.get(ATTEMPT_HEADER, 0)
    if isinstance(raw, bool) or raw is None:
        return 0
    if isinstance(raw, bytes):
        try:
            raw = raw.decode("ascii")
        except UnicodeDecodeError:
            return 0
    try:
        value = int(raw)
    except (TypeError, ValueError):
        return 0
    return max(value, 0)


def retry_delay(attempt: int) -> timedelta:
    """Delay applied when ``attempt`` fails and the next copy is scheduled."""
    index = min(max(attempt, 0), len(RETRY_DELAYS_SECONDS) - 1)
    return timedelta(seconds=RETRY_DELAYS_SECONDS[index])


def disposition(*, attempt: int, max_attempts: int, poison: bool) -> Disposition:
    """Decide where a failed delivery goes. Success is not passed here."""
    if max_attempts < 1:
        raise ValueError("max_attempts must be at least 1")
    if poison or attempt + 1 >= max_attempts:
        return Disposition.DEAD
    return Disposition.RETRY


def failure_reason(exc: BaseException) -> str:
    """A short reason safe to put in a header. Exception text is not included."""
    if isinstance(exc, PoisonMessage):
        return exc.reason[:200]
    return type(exc).__name__
