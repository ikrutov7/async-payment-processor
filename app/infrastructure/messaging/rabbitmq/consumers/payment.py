"""Manual-ack consumer for ``payments.new``.

FastStream 0.7 removes its acknowledgement middleware when the subscriber uses
``AckPolicy.MANUAL``, so this consumer acknowledges every delivery it finishes.
A retry publishes a new message and only then acknowledges the original.
Requeue is not used. If the retry or DLQ publish is not confirmed, the
original is rejected without requeue and the main queue's dead-letter
exchange stores it once.

A redelivered message is handled again. The handler records ``event_id`` in
the same transaction as the payment update, so a crash after commit and
before this acknowledgement does not apply the payment a second time.
"""

from collections.abc import Mapping
from datetime import timedelta
from typing import Any, Protocol
from uuid import UUID

import structlog
from faststream import AckPolicy
from faststream.rabbit import RabbitBroker, RabbitMessage
from pydantic import ValidationError

from app.infrastructure.messaging.rabbitmq.errors import PublishNotConfirmed
from app.infrastructure.messaging.rabbitmq.publishers.payment import RabbitPaymentPublisher
from app.infrastructure.messaging.rabbitmq.retry import (
    Disposition,
    PoisonMessage,
    attempt_from_headers,
    disposition,
    failure_reason,
    retry_delay,
)
from app.infrastructure.messaging.rabbitmq.schema import PaymentCreatedEnvelope
from app.infrastructure.messaging.rabbitmq.topology import PAYMENTS_EXCHANGE, PAYMENTS_NEW


class PaymentCreatedHandler(Protocol):
    async def handle(self, event: PaymentCreatedEnvelope) -> None:
        """Process one delivery. Raise ``PoisonMessage`` to skip retries."""


class Delivery(Protocol):
    headers: Mapping[str, Any]
    redelivered: bool

    async def ack(self) -> None: ...

    async def nack(self, *, requeue: bool = False) -> None: ...


class RabbitDelivery:
    def __init__(self, message: RabbitMessage) -> None:
        self._message = message
        self.headers = message.headers
        self.redelivered = bool(getattr(message.raw_message, "redelivered", False))

    async def ack(self) -> None:
        await self._message.ack()

    async def nack(self, *, requeue: bool = False) -> None:
        if requeue:
            raise RuntimeError("requeue is disabled; publish a retry or dead-letter instead")
        await self._message.nack(requeue=False)


class PaymentConsumer:
    def __init__(
        self,
        publisher: RabbitPaymentPublisher,
        handler: PaymentCreatedHandler,
        *,
        max_attempts: int,
        retry_base: timedelta = timedelta(seconds=5),
        retry_cap: timedelta = timedelta(seconds=300),
    ) -> None:
        if max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        if retry_cap < retry_base or retry_base <= timedelta(0):
            raise ValueError("retry cap must be at least the base")
        self._publisher = publisher
        self._handler = handler
        self._max_attempts = max_attempts
        self._retry_base = retry_base
        self._retry_cap = retry_cap

    async def handle(self, body: object, delivery: Delivery) -> None:
        attempt = attempt_from_headers(delivery.headers)
        try:
            event = _parse(body)
        except PoisonMessage as exc:
            await self._dead(delivery, body, attempt, exc, event=None)
            return

        try:
            await self._handler.handle(event)
        except PoisonMessage as exc:
            await self._dead(delivery, event.body(), attempt, exc, event=event)
            return
        except Exception as exc:
            await self._settle_failure(delivery, event, attempt, exc=exc)
            return

        await delivery.ack()
        structlog.get_logger("app.rabbitmq").info(
            "payment_message_acked",
            event_id=str(event.event_id),
            payment_id=str(event.payment_id),
            attempt=attempt,
        )

    async def _settle_failure(
        self,
        delivery: Delivery,
        event: PaymentCreatedEnvelope,
        attempt: int,
        *,
        exc: BaseException,
    ) -> None:
        decision = disposition(
            attempt=attempt,
            max_attempts=self._max_attempts,
            poison=False,
        )
        if decision is Disposition.DEAD:
            await self._dead(delivery, event.body(), attempt, exc, event=event)
            return
        await self._retry(delivery, event, attempt, reason=failure_reason(exc))

    async def _retry(
        self,
        delivery: Delivery,
        event: PaymentCreatedEnvelope,
        attempt: int,
        *,
        reason: str,
    ) -> None:
        next_attempt = attempt + 1
        delay = retry_delay(attempt + 1, base=self._retry_base, cap=self._retry_cap)
        try:
            await self._publisher.publish_retry(event, attempt=next_attempt, delay=delay)
        except PublishNotConfirmed:
            await self._reject(delivery, event.event_id, event.payment_id, attempt)
            return
        await delivery.ack()
        structlog.get_logger("app.rabbitmq").warning(
            "payment_message_retry_scheduled",
            event_id=str(event.event_id),
            payment_id=str(event.payment_id),
            attempt=next_attempt,
            delay_seconds=delay.total_seconds(),
            reason=reason,
        )

    async def _dead(
        self,
        delivery: Delivery,
        body: object,
        attempt: int,
        exc: BaseException,
        *,
        event: PaymentCreatedEnvelope | None,
    ) -> None:
        reason = failure_reason(exc)
        event_id = None if event is None else event.event_id
        payment_id = None if event is None else event.payment_id
        try:
            await self._publisher.publish_dead(
                _dead_body(body),
                attempt=attempt,
                reason=reason,
                event_id=event_id,
                payment_id=payment_id,
            )
        except PublishNotConfirmed:
            await self._reject(delivery, event_id, payment_id, attempt)
            return
        await delivery.ack()
        structlog.get_logger("app.rabbitmq").warning(
            "payment_message_dead",
            event_id=None if event_id is None else str(event_id),
            payment_id=None if payment_id is None else str(payment_id),
            attempt=attempt,
            reason=reason,
        )

    async def _reject(
        self,
        delivery: Delivery,
        event_id: UUID | None,
        payment_id: UUID | None,
        attempt: int,
    ) -> None:
        await delivery.nack(requeue=False)
        structlog.get_logger("app.rabbitmq").warning(
            "payment_message_rejected",
            event_id=None if event_id is None else str(event_id),
            payment_id=None if payment_id is None else str(payment_id),
            attempt=attempt,
        )


def _parse(body: object) -> PaymentCreatedEnvelope:
    if not isinstance(body, dict):
        raise PoisonMessage("invalid_body")
    try:
        return PaymentCreatedEnvelope.model_validate(body)
    except ValidationError as exc:
        raise PoisonMessage("invalid_payment_created") from exc


def _dead_body(body: object) -> dict[str, Any]:
    if isinstance(body, dict):
        return body
    return {"invalid_body": True}


def register_payment_consumer(broker: RabbitBroker, consumer: PaymentConsumer) -> None:
    @broker.subscriber(
        PAYMENTS_NEW,
        PAYMENTS_EXCHANGE,
        ack_policy=AckPolicy.MANUAL,
        title="payment.created",
        description="Manual acknowledgement. Retries are republished; the original is then acked.",
    )
    async def consume_payment_created(body: Any, message: RabbitMessage) -> None:
        await consumer.handle(body, RabbitDelivery(message))
