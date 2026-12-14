from datetime import UTC, datetime


class SystemClock:
    """Wall clock in UTC. Matches the ``Clock`` port structurally."""

    def now(self) -> datetime:
        return datetime.now(UTC)
