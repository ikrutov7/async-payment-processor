"""Publish committed outbox rows. The database transaction never covers RabbitMQ."""

import asyncio
from collections.abc import Callable
from datetime import timedelta

import structlog

from app.application.interfaces.clock import Clock
from app.application.interfaces.payment_work import PaymentWork
from app.application.interfaces.publisher import MessagePublisher
from app.core.logging import redact_secrets
from app.domain.entities.outbox import OutboxMessage

_MAX_BACKOFF_SHIFT = 20


def backoff_delay(attempts: int, *, base: timedelta, cap: timedelta) -> timedelta:
    """Exponential delay for a finished attempt. ``attempts`` is the value before the increment."""
    if base <= timedelta(0):
        raise ValueError("backoff base must be greater than 0")
    if cap < base:
        raise ValueError("backoff cap must be at least the base")
    shift = min(max(attempts, 0), _MAX_BACKOFF_SHIFT)
    delay = base * (2**shift)
    if delay > cap:
        return cap
    return delay


class OutboxPublisher:
    """Claim a batch, commit, publish, then mark the row or schedule a retry.

    Delivery is at-least-once. A crash after the broker confirms and before
    ``published`` leaves the lease in place. The next publisher takes that row
    when the lease expires and publishes the same ``event_id`` again.
    """

    def __init__(
        self,
        work_factory: Callable[[], PaymentWork],
        publisher: MessagePublisher,
        clock: Clock,
        *,
        worker_id: str,
        batch_size: int,
        lease: timedelta,
        backoff_base: timedelta,
        backoff_cap: timedelta,
        event_types: tuple[str, ...],
    ) -> None:
        if not worker_id.strip():
            raise ValueError("worker_id must be non-blank")
        self._work_factory = work_factory
        self._publisher = publisher
        self._clock = clock
        self._worker_id = worker_id
        self._batch_size = batch_size
        self._lease = lease
        self._backoff_base = backoff_base
        self._backoff_cap = backoff_cap
        self._event_types = event_types

    async def publish_batch(self) -> int:
        claimed = await self._claim()
        for message in claimed:
            await self._publish_one(message)
        return len(claimed)

    async def _claim(self) -> list[OutboxMessage]:
        if not self._event_types:
            return []
        now = self._clock.now()
        async with self._work_factory() as work:
            claimed = await work.outbox.claim_due(
                worker_id=self._worker_id,
                now=now,
                lease=self._lease,
                limit=self._batch_size,
                event_types=self._event_types,
            )
            await work.commit()
        if claimed:
            structlog.get_logger("app.outbox").info(
                "outbox_batch_claimed",
                worker_id=self._worker_id,
                count=len(claimed),
            )
        return claimed

    async def _publish_one(self, message: OutboxMessage) -> None:
        try:
            await self._publisher.publish(
                message_id=message.id,
                routing_key=message.event_type,
                payload=message.payload,
            )
        except Exception as exc:
            await self._reschedule(message, exc)
            return
        await self._mark_published(message)

    async def _mark_published(self, message: OutboxMessage) -> None:
        published_at = self._clock.now()
        try:
            async with self._work_factory() as work:
                owned = await work.outbox.mark_published(
                    message.id,
                    worker_id=self._worker_id,
                    published_at=published_at,
                )
                await work.commit()
        except Exception as exc:
            structlog.get_logger("app.outbox").warning(
                "outbox_mark_failed",
                worker_id=self._worker_id,
                event_id=str(message.id),
                error_type=type(exc).__name__,
                error=redact_secrets(str(exc)),
            )
            return
        log = structlog.get_logger("app.outbox")
        if owned:
            log.info(
                "outbox_event_published",
                worker_id=self._worker_id,
                event_id=str(message.id),
                event_type=message.event_type,
            )
            return
        log.warning(
            "outbox_lease_lost",
            worker_id=self._worker_id,
            event_id=str(message.id),
            event_type=message.event_type,
        )

    async def _reschedule(self, message: OutboxMessage, exc: Exception) -> None:
        now = self._clock.now()
        delay = backoff_delay(message.attempts, base=self._backoff_base, cap=self._backoff_cap)
        error_type = type(exc).__name__
        try:
            async with self._work_factory() as work:
                owned = await work.outbox.reschedule(
                    message.id,
                    worker_id=self._worker_id,
                    next_attempt_at=now + delay,
                    last_error=error_type,
                )
                await work.commit()
        except Exception as reschedule_error:
            structlog.get_logger("app.outbox").warning(
                "outbox_reschedule_failed",
                worker_id=self._worker_id,
                event_id=str(message.id),
                error_type=type(reschedule_error).__name__,
                error=redact_secrets(str(reschedule_error)),
            )
            return
        log = structlog.get_logger("app.outbox")
        if not owned:
            log.warning(
                "outbox_lease_lost",
                worker_id=self._worker_id,
                event_id=str(message.id),
                event_type=message.event_type,
            )
            return
        log.warning(
            "outbox_retry_scheduled",
            worker_id=self._worker_id,
            event_id=str(message.id),
            event_type=message.event_type,
            attempt=message.attempts + 1,
            delay_seconds=delay.total_seconds(),
            error_type=error_type,
        )


class OutboxRelay:
    """Poll until ``stop`` is set. The current batch finishes before the process exits."""

    def __init__(self, publisher: OutboxPublisher, *, poll_interval: timedelta) -> None:
        if poll_interval <= timedelta(0):
            raise ValueError("poll_interval must be greater than 0")
        self._publisher = publisher
        self._poll_interval = poll_interval

    async def run(self, stop: asyncio.Event) -> None:
        log = structlog.get_logger("app.outbox")
        log.info("outbox_relay_started")
        try:
            while not stop.is_set():
                try:
                    claimed = await self._publisher.publish_batch()
                except Exception as exc:
                    log.warning(
                        "outbox_batch_failed",
                        error_type=type(exc).__name__,
                        error=redact_secrets(str(exc)),
                    )
                    claimed = 0
                if stop.is_set():
                    break
                if claimed == 0:
                    await _wait(stop, self._poll_interval)
        finally:
            log.info("outbox_relay_stopped")


async def _wait(stop: asyncio.Event, interval: timedelta) -> None:
    try:
        await asyncio.wait_for(stop.wait(), timeout=interval.total_seconds())
    except TimeoutError:
        return
