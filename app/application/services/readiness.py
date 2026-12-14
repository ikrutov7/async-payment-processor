import structlog

from app.application.dto.health import Readiness
from app.application.interfaces.database import DatabaseProbe


class ReadinessService:
    """Report whether this process can use its database.

    The service does not know which driver implements the probe. A failure is
    an unready dependency, not an unhandled exception for the caller.
    """

    def __init__(self, probe: DatabaseProbe) -> None:
        self._probe = probe
        self._log = structlog.get_logger("app.readiness")

    async def check(self) -> Readiness:
        try:
            await self._probe.ping()
        except Exception as exc:
            self._log.warning("database_probe_failed", error_type=type(exc).__name__)
            return Readiness(database_ok=False)
        return Readiness(database_ok=True)
