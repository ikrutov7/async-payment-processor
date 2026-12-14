from typing import Protocol, runtime_checkable


@runtime_checkable
class DatabaseProbe(Protocol):
    async def ping(self) -> None:
        """Raise when the database cannot answer a trivial query."""
