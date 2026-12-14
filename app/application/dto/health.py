from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Readiness:
    """Result of the process readiness check."""

    database_ok: bool

    @property
    def ready(self) -> bool:
        return self.database_ok
