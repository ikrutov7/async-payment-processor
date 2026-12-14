from typing import Literal, Self

from pydantic import BaseModel

from app.application.dto.health import Readiness


class HealthChecks(BaseModel):
    database: Literal["ok", "unavailable"]


class HealthLiveResponse(BaseModel):
    status: Literal["live"]


class HealthReadyResponse(BaseModel):
    status: Literal["ready", "not_ready"]
    checks: HealthChecks

    @classmethod
    def from_readiness(cls, report: Readiness) -> Self:
        database: Literal["ok", "unavailable"] = "ok" if report.database_ok else "unavailable"
        status: Literal["ready", "not_ready"] = "ready" if report.ready else "not_ready"
        return cls(status=status, checks=HealthChecks(database=database))
