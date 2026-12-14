from datetime import datetime, timedelta

_MAX_LEASE = timedelta(seconds=120)
_MAX_BATCH = 100


def validate_claim(*, worker_id: str | None, now: datetime, lease: timedelta, limit: int) -> None:
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("now must be timezone-aware")
    if lease <= timedelta(0) or lease > _MAX_LEASE:
        raise ValueError("lease must be greater than 0 and at most 120 seconds")
    if limit < 0 or limit > _MAX_BATCH:
        raise ValueError("limit must be between 0 and 100")
    if worker_id is None:
        return
    if not isinstance(worker_id, str) or not worker_id.strip() or len(worker_id) > 128:
        raise ValueError("worker_id must be a non-blank string of at most 128 characters")


def trim_error(last_error: str) -> str:
    if len(last_error) <= 2000:
        return last_error
    return last_error[:2000]
