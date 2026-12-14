from typing import Protocol, runtime_checkable


@runtime_checkable
class UnitOfWork(Protocol):
    """Transaction boundary for one use case.

    Implementations are async context managers. The use case calls ``commit``
    when the work must become durable. Leaving the context without ``commit``
    discards the transaction. HTTP and AMQP calls stay outside the context.
    """

    async def commit(self) -> None:
        """Persist the current transaction."""

    async def rollback(self) -> None:
        """Discard the current transaction."""
