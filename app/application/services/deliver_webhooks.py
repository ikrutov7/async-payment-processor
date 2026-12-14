"""Send webhook deliveries that are already stored in PostgreSQL.

The claim transaction commits before HTTP. A crash before that commit leaves
the row pending. A crash after the claim and before the status update leaves
a lease; the next worker takes the row when the lease expires and may POST
the same ``event_id`` again.
"""

import asyncio
import json
from collections.abc import Callable
from datetime import timedelta

import structlog

from app.application.interfaces.clock import Clock
from app.application.interfaces.payment_work import PaymentWork
from app.application.interfaces.webhook import WebhookCall, WebhookClient
from app.application.services.webhook_policy import (
    DeliveryOutcome,
    attempt_error,
    decide_attempt,
    retry_delay,
)
from app.core.logging import redact_secrets
from app.domain.entities.webhook_delivery import WebhookDelivery
from app.domain.validation import JsonObject


class WebhookDispatcher:
    """Claim a batch, commit the lease, then POST outside the transaction."""

    def __init__(
        self,
        work_factory: Callable[[], PaymentWork],
        client: WebhookClient,
        clock: Clock,
        *,
        batch_size: int,
        lease: timedelta,
        max_attempts: int,
        backoff_base: timedelta,
        backoff_cap: timedelta,
    ) -> None:
        if batch_size < 1:
            raise ValueError("batch_size must be at least 1")
        if max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        self._work_factory = work_factory
        self._client = client
        self._clock = clock
        self._batch_size = batch_size
        self._lease = lease
        self._max_attempts = max_attempts
        self._backoff_base = backoff_base
        self._backoff_cap = backoff_cap

    async def deliver_batch(self) -> int:
        claimed = await self._claim()
        for delivery in claimed:
            await self._deliver_one(delivery)
        return len(claimed)

    async def _claim(self) -> list[WebhookDelivery]:
        now = self._clock.now()
        async with self._work_factory() as work:
            claimed = await work.webhook_deliveries.claim_due(
                now=now,
                lease=self._lease,
                limit=self._batch_size,
            )
            await work.commit()
        if claimed:
            structlog.get_logger("app.webhook").info("webhook_batch_claimed", count=len(claimed))
        return claimed

    async def _deliver_one(self, delivery: WebhookDelivery) -> None:
        if delivery.locked_until is None:
            return
        body = notification_body(delivery.payload)
        try:
            call = await self._client.deliver(
                url=delivery.webhook_url,
                body=body,
                event_id=str(delivery.event_id),
            )
        except Exception as exc:
            call = WebhookCall(error=_exception_code(exc))
            structlog.get_logger("app.webhook").warning(
                "webhook_attempt_failed",
                delivery_id=str(delivery.id),
                event_id=str(delivery.event_id),
                error=call.error,
            )
        outcome = decide_attempt(
            attempts=delivery.attempts,
            max_attempts=self._max_attempts,
            status_code=call.status_code,
            error=call.error,
        )
        error = attempt_error(status_code=call.status_code, error=call.error)
        if outcome is DeliveryOutcome.DELIVERED:
            await self._mark_delivered(delivery)
            return
        if outcome is DeliveryOutcome.FAILED:
            await self._mark_failed(delivery, error)
            return
        await self._reschedule(delivery, error)

    async def _mark_delivered(self, delivery: WebhookDelivery) -> None:
        if delivery.locked_until is None:
            return
        try:
            async with self._work_factory() as work:
                owned = await work.webhook_deliveries.mark_delivered(
                    delivery.id,
                    locked_until=delivery.locked_until,
                    delivered_at=self._clock.now(),
                )
                await work.commit()
        except Exception as exc:
            _log_finish_failed(delivery, exc)
            return
        _log_ownership("webhook_delivered", delivery, owned)

    async def _mark_failed(self, delivery: WebhookDelivery, error: str) -> None:
        if delivery.locked_until is None:
            return
        try:
            async with self._work_factory() as work:
                owned = await work.webhook_deliveries.mark_failed(
                    delivery.id,
                    locked_until=delivery.locked_until,
                    last_error=error,
                )
                await work.commit()
        except Exception as exc:
            _log_finish_failed(delivery, exc)
            return
        _log_ownership("webhook_failed", delivery, owned, error=error)

    async def _reschedule(self, delivery: WebhookDelivery, error: str) -> None:
        if delivery.locked_until is None:
            return
        delay = retry_delay(delivery.attempts, base=self._backoff_base, cap=self._backoff_cap)
        try:
            async with self._work_factory() as work:
                owned = await work.webhook_deliveries.reschedule(
                    delivery.id,
                    locked_until=delivery.locked_until,
                    next_attempt_at=self._clock.now() + delay,
                    last_error=error,
                )
                await work.commit()
        except Exception as exc:
            _log_finish_failed(delivery, exc)
            return
        log = structlog.get_logger("app.webhook")
        if not owned:
            log.warning(
                "webhook_lease_lost", delivery_id=str(delivery.id), event_id=str(delivery.event_id)
            )
            return
        log.warning(
            "webhook_retry_scheduled",
            delivery_id=str(delivery.id),
            event_id=str(delivery.event_id),
            attempt=delivery.attempts + 1,
            delay_seconds=delay.total_seconds(),
            error=error,
        )


class WebhookWorker:
    """Poll until ``stop`` is set. The current batch finishes before the process exits."""

    def __init__(self, dispatcher: WebhookDispatcher, *, poll_interval: timedelta) -> None:
        if poll_interval <= timedelta(0):
            raise ValueError("poll_interval must be greater than 0")
        self._dispatcher = dispatcher
        self._poll_interval = poll_interval

    async def run(self, stop: asyncio.Event) -> None:
        log = structlog.get_logger("app.webhook")
        log.info("webhook_worker_started")
        try:
            while not stop.is_set():
                try:
                    claimed = await self._dispatcher.deliver_batch()
                except Exception as exc:
                    log.warning(
                        "webhook_batch_failed",
                        error_type=type(exc).__name__,
                        error=redact_secrets(str(exc)),
                    )
                    claimed = 0
                if stop.is_set():
                    break
                if claimed == 0:
                    await _wait(stop, self._poll_interval)
        finally:
            log.info("webhook_worker_stopped")


def notification_body(payload: JsonObject) -> bytes:
    """Stable JSON for the stored snapshot. Retries send these same bytes."""
    return json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()


def _exception_code(exc: Exception) -> str:
    code = type(exc).__name__
    if code.isidentifier() and len(code) <= 64:
        return code
    return "webhook_error"


def _log_finish_failed(delivery: WebhookDelivery, exc: Exception) -> None:
    structlog.get_logger("app.webhook").warning(
        "webhook_finish_failed",
        delivery_id=str(delivery.id),
        event_id=str(delivery.event_id),
        error_type=type(exc).__name__,
        error=redact_secrets(str(exc)),
    )


def _log_ownership(
    event: str, delivery: WebhookDelivery, owned: bool, *, error: str | None = None
) -> None:
    log = structlog.get_logger("app.webhook")
    if owned:
        log.info(event, delivery_id=str(delivery.id), event_id=str(delivery.event_id), error=error)
        return
    log.warning("webhook_lease_lost", delivery_id=str(delivery.id), event_id=str(delivery.event_id))


async def _wait(stop: asyncio.Event, interval: timedelta) -> None:
    try:
        await asyncio.wait_for(stop.wait(), timeout=interval.total_seconds())
    except TimeoutError:
        return
