"""Publisher used by the outbox relay. The API process does not import it."""

from collections.abc import Mapping
from datetime import timedelta
from typing import Any, Protocol
from uuid import UUID

import structlog

from app.domain.events.payment import PAYMENT_PROCESSING_REQUESTED
from app.domain.validation import JsonObject
from app.infrastructure.messaging.rabbitmq.errors import (
    PublishNotConfirmed,
    UnsupportedRoutingKey,
)
from app.infrastructure.messaging.rabbitmq.retry import (
    ATTEMPT_HEADER,
    FAILURE_REASON_HEADER,
)
from app.infrastructure.messaging.rabbitmq.schema import PaymentCreatedEnvelope
from app.infrastructure.messaging.rabbitmq.topology import (
    PAYMENT_CREATED,
    PAYMENT_FAILED,
    PAYMENT_RETRY,
    PAYMENTS_DLX,
    PAYMENTS_EXCHANGE,
    PAYMENTS_RETRY_EXCHANGE,
)

_CREATED_SOURCES = frozenset({PAYMENT_PROCESSING_REQUESTED, PAYMENT_CREATED})


class ConfirmingBroker(Protocol):
    async def publish(
        self,
        message: object = None,
        queue: str = "",
        exchange: object = None,
        **kwargs: Any,
    ) -> object: ...


class RabbitPaymentPublisher:
    """Publish persistent messages and wait for a publisher confirm.

    ``payment.processing_requested`` in the outbox is published as the
    ``payment.created`` envelope. Webhook routes are not part of this topology
    and are rejected so the relay can keep the row.
    """

    def __init__(self, broker: ConfirmingBroker, *, timeout_seconds: float) -> None:
        self._broker = broker
        self._timeout = timeout_seconds

    async def publish(self, *, message_id: UUID, routing_key: str, payload: JsonObject) -> None:
        if routing_key not in _CREATED_SOURCES:
            structlog.get_logger("app.rabbitmq").warning(
                "rabbitmq_route_rejected",
                routing_key=routing_key,
            )
            raise UnsupportedRoutingKey(routing_key)
        envelope = PaymentCreatedEnvelope.from_outbox(message_id=message_id, payload=payload)
        await self.publish_created(envelope)

    async def replay_dead_letter(self, envelope: PaymentCreatedEnvelope) -> None:
        """Publish a DLQ envelope back to ``payments.new`` with a fresh attempt.

        ``event_id``, ``correlation_id``, and the payload are the stored ones.
        Nothing reads the DLQ automatically. An operator calls this after the
        cause of the failure has been fixed.
        """
        await self.publish_created(envelope)
        structlog.get_logger("app.rabbitmq").info(
            "payment_dead_letter_replayed",
            event_id=str(envelope.event_id),
            payment_id=str(envelope.payment_id),
        )

    async def publish_created(self, envelope: PaymentCreatedEnvelope) -> None:
        await self._send(
            envelope.body(),
            exchange=PAYMENTS_EXCHANGE,
            routing_key=PAYMENT_CREATED,
            headers={ATTEMPT_HEADER: 0},
            expiration=None,
            correlation_id=str(envelope.correlation_id),
            message_id=str(envelope.event_id),
            message_type=PAYMENT_CREATED,
        )
        structlog.get_logger("app.rabbitmq").info(
            "payment_created_published",
            event_id=str(envelope.event_id),
            payment_id=str(envelope.payment_id),
            routing_key=PAYMENT_CREATED,
        )

    async def publish_retry(
        self,
        envelope: PaymentCreatedEnvelope,
        *,
        attempt: int,
        delay: timedelta,
    ) -> None:
        await self._send(
            envelope.body(),
            exchange=PAYMENTS_RETRY_EXCHANGE,
            routing_key=PAYMENT_RETRY,
            headers={ATTEMPT_HEADER: attempt},
            expiration=delay,
            correlation_id=str(envelope.correlation_id),
            message_id=str(envelope.event_id),
            message_type=PAYMENT_RETRY,
        )
        structlog.get_logger("app.rabbitmq").info(
            "payment_retry_published",
            event_id=str(envelope.event_id),
            payment_id=str(envelope.payment_id),
            attempt=attempt,
            delay_seconds=delay.total_seconds(),
            routing_key=PAYMENT_RETRY,
        )

    async def publish_dead(
        self,
        body: Mapping[str, Any],
        *,
        attempt: int,
        reason: str,
        event_id: UUID | None,
        payment_id: UUID | None,
    ) -> None:
        await self._send(
            dict(body),
            exchange=PAYMENTS_DLX,
            routing_key=PAYMENT_FAILED,
            headers={
                ATTEMPT_HEADER: attempt,
                FAILURE_REASON_HEADER: reason[:200],
            },
            expiration=None,
            correlation_id=None if payment_id is None else str(payment_id),
            message_id=None if event_id is None else str(event_id),
            message_type=PAYMENT_FAILED,
        )
        structlog.get_logger("app.rabbitmq").warning(
            "payment_dead_published",
            event_id=None if event_id is None else str(event_id),
            payment_id=None if payment_id is None else str(payment_id),
            attempt=attempt,
            reason=reason[:200],
            routing_key=PAYMENT_FAILED,
        )

    async def _send(
        self,
        body: Mapping[str, Any],
        *,
        exchange: object,
        routing_key: str,
        headers: dict[str, int | str],
        expiration: timedelta | None,
        correlation_id: str | None,
        message_id: str | None,
        message_type: str,
    ) -> None:
        try:
            frame = await self._broker.publish(
                dict(body),
                exchange=exchange,
                routing_key=routing_key,
                persist=True,
                mandatory=True,
                headers=headers,
                correlation_id=correlation_id,
                message_id=message_id,
                message_type=message_type,
                expiration=expiration,
                timeout=self._timeout,
            )
        except Exception as exc:
            structlog.get_logger("app.rabbitmq").warning(
                "rabbitmq_publish_failed",
                routing_key=routing_key,
                error_type=type(exc).__name__,
            )
            raise PublishNotConfirmed(routing_key) from exc
        if frame is None:
            raise PublishNotConfirmed(routing_key)
