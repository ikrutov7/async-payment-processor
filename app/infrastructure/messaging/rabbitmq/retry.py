"""Finite retry decisions. Nothing in this module requeues a message."""

from collections.abc import Mapping
from datetime import timedelta
from enum import Enum
from typing import Any

ATTEMPT_HEADER = "x-attempt"
FAILURE_REASON_HEADER = "x-failure-reason"
_MAX_SHIFT = 20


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


def retry_delay(attempt: int, *, base: timedelta, cap: timedelta) -> timedelta:
    """Delay after a failed try. ``attempt`` is 1-based.

    ``delay = base * 2^(attempt - 1)``, and never above ``cap``. The consumer
    passes the header value plus one, because ``x-attempt`` starts at zero.
    """
    if attempt < 1:
        raise ValueError("attempt must be at least 1")
    if base <= timedelta(0):
        raise ValueError("retry base must be greater than 0")
    if cap < base:
        raise ValueError("retry cap must be at least the base")
    shift = min(attempt - 1, _MAX_SHIFT)
    delay = base * (2**shift)
    if delay > cap:
        return cap
    return delay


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
