import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from faststream import AckPolicy
from faststream.rabbit import ExchangeType, RabbitBroker
from pydantic import ValidationError

from app.core.logging import configure_logging
from app.domain.events.payment import PAYMENT_PROCESSING_REQUESTED, WEBHOOK_DELIVERY_REQUESTED
from app.infrastructure.messaging.rabbitmq.application import build_messaging
from app.infrastructure.messaging.rabbitmq.broker import RedactingLogger, create_broker
from app.infrastructure.messaging.rabbitmq.consumers.payment import (
    PaymentConsumer,
    RabbitDelivery,
)
from app.infrastructure.messaging.rabbitmq.errors import (
    PublishNotConfirmed,
    UnsupportedRoutingKey,
)
from app.infrastructure.messaging.rabbitmq.publishers.payment import RabbitPaymentPublisher
from app.infrastructure.messaging.rabbitmq.retry import (
    ATTEMPT_HEADER,
    Disposition,
    attempt_from_headers,
    disposition,
    retry_delay,
)
from app.infrastructure.messaging.rabbitmq.schema import PaymentCreatedEnvelope
from app.infrastructure.messaging.rabbitmq.topology import (
    BINDINGS,
    DELIVERY_LIMIT,
    PAYMENT_CREATED,
    PAYMENT_FAILED,
    PAYMENT_RETRY,
    PAYMENTS_DLQ,
    PAYMENTS_DLX,
    PAYMENTS_EXCHANGE,
    PAYMENTS_NEW,
    PAYMENTS_RETRY,
    PAYMENTS_RETRY_EXCHANGE,
    RETRY_QUEUE_TTL_MS,
)
from tests.conftest import make_settings

ROOT = Path(__file__).resolve().parents[2]


class RecordingBroker:
    def __init__(self, frame: object = "confirmed", error: BaseException | None = None) -> None:
        self.frame = frame
        self.error = error
        self.calls: list[dict[str, Any]] = []

    async def publish(
        self,
        message: object = None,
        queue: str = "",
        exchange: object = None,
        **kwargs: Any,
    ) -> object:
        self.calls.append(
            {"message": message, "queue": queue, "exchange": exchange, "kwargs": kwargs}
        )
        if self.error is not None:
            raise self.error
        return self.frame


class FakeDelivery:
    def __init__(self, headers: dict[str, Any] | None = None, *, redelivered: bool = False) -> None:
        self.headers = headers or {}
        self.redelivered = redelivered
        self.acks = 0
        self.nacks: list[bool] = []

    async def ack(self) -> None:
        self.acks += 1

    async def nack(self, *, requeue: bool = False) -> None:
        self.nacks.append(requeue)


class RecordingHandler:
    def __init__(self, error: BaseException | None = None) -> None:
        self.error = error
        self.events: list[PaymentCreatedEnvelope] = []

    async def handle(self, event: PaymentCreatedEnvelope) -> None:
        self.events.append(event)
        if self.error is not None:
            raise self.error


def _payload(payment_id: UUID | None = None) -> dict[str, str]:
    return {
        "payment_id": str(payment_id or uuid4()),
        "amount": "10.00",
        "currency": "RUB",
        "occurred_at": datetime(2026, 12, 14, 12, 0, tzinfo=UTC).isoformat(),
    }


def _envelope() -> PaymentCreatedEnvelope:
    message_id = uuid4()
    return PaymentCreatedEnvelope.from_outbox(message_id=message_id, payload=_payload())


def test_topology_is_durable_and_finite() -> None:
    exchanges = {
        PAYMENTS_EXCHANGE: "payments.exchange",
        PAYMENTS_RETRY_EXCHANGE: "payments.retry.exchange",
        PAYMENTS_DLX: "payments.dlx",
    }
    for exchange, name in exchanges.items():
        assert exchange.name == name
        assert exchange.type is ExchangeType.DIRECT
        assert exchange.durable is True
        assert exchange.auto_delete is False
        assert exchange.robust is True

    assert PAYMENTS_NEW.arguments == {
        "x-queue-type": "quorum",
        "x-dead-letter-exchange": "payments.dlx",
        "x-dead-letter-routing-key": PAYMENT_FAILED,
        "x-dead-letter-strategy": "at-least-once",
        "x-delivery-limit": DELIVERY_LIMIT,
    }
    assert PAYMENTS_RETRY.arguments == {
        "x-queue-type": "quorum",
        "x-dead-letter-exchange": "payments.exchange",
        "x-dead-letter-routing-key": PAYMENT_CREATED,
        "x-dead-letter-strategy": "at-least-once",
        "x-message-ttl": RETRY_QUEUE_TTL_MS,
        "x-delivery-limit": DELIVERY_LIMIT,
    }
    assert "x-dead-letter-exchange" not in (PAYMENTS_DLQ.arguments or {})
    assert "x-message-ttl" not in (PAYMENTS_DLQ.arguments or {})

    for queue in (PAYMENTS_NEW, PAYMENTS_RETRY, PAYMENTS_DLQ):
        assert queue.durable is True
        assert queue.robust is True
        assert queue.auto_delete is False
        assert queue.exclusive is False

    routes = {binding.queue.name: binding.routing_key for binding in BINDINGS}
    assert routes == {
        "payments.new": PAYMENT_CREATED,
        "payments.retry": PAYMENT_RETRY,
        "payments.dlq": PAYMENT_FAILED,
    }
    assert RETRY_QUEUE_TTL_MS == 300_000
    assert PAYMENTS_NEW.arguments["x-dead-letter-exchange"] != "payments.retry.exchange"


def test_retry_schedule_stops_at_the_attempt_cap() -> None:
    base = timedelta(seconds=5)
    cap = timedelta(seconds=300)
    assert retry_delay(1, base=base, cap=cap) == timedelta(seconds=5)
    assert retry_delay(2, base=base, cap=cap) == timedelta(seconds=10)
    assert retry_delay(3, base=base, cap=cap) == timedelta(seconds=20)
    assert retry_delay(20, base=base, cap=cap) == cap
    assert disposition(attempt=0, max_attempts=3, poison=False) is Disposition.RETRY
    assert disposition(attempt=1, max_attempts=3, poison=False) is Disposition.RETRY
    assert disposition(attempt=2, max_attempts=3, poison=False) is Disposition.DEAD
    assert disposition(attempt=0, max_attempts=3, poison=True) is Disposition.DEAD
    assert attempt_from_headers(None) == 0
    assert attempt_from_headers({ATTEMPT_HEADER: "2"}) == 2
    assert attempt_from_headers({ATTEMPT_HEADER: True}) == 0
    assert attempt_from_headers({ATTEMPT_HEADER: -3}) == 0


def test_create_broker_does_not_connect_and_confirms_publishes() -> None:
    broker = create_broker("amqp://user:secret@127.0.0.1:1/unused", prefetch_count=7)
    channel = broker.config.channel_manager._ChannelManagerImpl__default_channel  # type: ignore[attr-defined]
    assert isinstance(broker, RabbitBroker)
    assert broker._connection is None
    assert broker.config.ack_policy is AckPolicy.MANUAL
    assert channel.prefetch_count == 7
    assert channel.publisher_confirms is True
    assert channel.on_return_raises is True


def test_redacting_logger_strips_url_userinfo(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging(make_settings(log_json=True))
    RedactingLogger().log(
        logging.ERROR,
        "connect failed: amqp://payments:secret@rabbit:5672/vhost",
        exc_info=ConnectionError("amqp://payments:secret@rabbit:5672/vhost"),
    )
    captured = capsys.readouterr().out
    assert "secret" not in captured
    assert "***@" in captured
    assert "rabbitmq_client" in captured


def test_envelope_maps_the_outbox_row() -> None:
    message_id = uuid4()
    payment_id = uuid4()
    envelope = PaymentCreatedEnvelope.from_outbox(
        message_id=message_id,
        payload=_payload(payment_id),
    )
    assert envelope.event_id == message_id
    assert envelope.event_type == PAYMENT_CREATED
    assert envelope.correlation_id == payment_id
    assert envelope.payload["amount"] == "10.00"
    with pytest.raises(ValidationError):
        PaymentCreatedEnvelope.model_validate({**envelope.body(), "extra": True})
    with pytest.raises(ValidationError):
        PaymentCreatedEnvelope(
            event_id=message_id,
            event_type=PAYMENT_CREATED,
            payment_id=payment_id,
            occurred_at=datetime(2026, 12, 14, 12, 0),
            correlation_id=payment_id,
            payload={},
        )


async def test_publisher_maps_processing_requested_and_waits_for_confirm() -> None:
    broker = RecordingBroker()
    publisher = RabbitPaymentPublisher(broker, timeout_seconds=5)
    message_id = uuid4()
    payload = _payload()
    await publisher.publish(
        message_id=message_id,
        routing_key=PAYMENT_PROCESSING_REQUESTED,
        payload=payload,
    )
    call = broker.calls[0]
    assert call["exchange"] is PAYMENTS_EXCHANGE
    assert call["kwargs"]["routing_key"] == PAYMENT_CREATED
    assert call["kwargs"]["persist"] is True
    assert call["kwargs"]["mandatory"] is True
    assert call["kwargs"]["headers"][ATTEMPT_HEADER] == 0
    assert call["kwargs"]["message_id"] == str(message_id)
    assert call["message"]["event_type"] == PAYMENT_CREATED
    assert call["message"]["correlation_id"] == payload["payment_id"]


async def test_publisher_rejects_webhook_route_and_missing_confirm() -> None:
    broker = RecordingBroker()
    publisher = RabbitPaymentPublisher(broker, timeout_seconds=5)
    with pytest.raises(UnsupportedRoutingKey):
        await publisher.publish(
            message_id=uuid4(),
            routing_key=WEBHOOK_DELIVERY_REQUESTED,
            payload=_payload(),
        )
    assert broker.calls == []

    silent = RecordingBroker(frame=None)
    with pytest.raises(PublishNotConfirmed) as caught:
        await RabbitPaymentPublisher(silent, timeout_seconds=5).publish_created(_envelope())
    assert "secret" not in str(caught.value)

    failing = RecordingBroker(error=ConnectionError("amqp://payments:secret@rabbit:5672/"))
    with pytest.raises(PublishNotConfirmed) as wrapped:
        await RabbitPaymentPublisher(failing, timeout_seconds=5).publish_created(_envelope())
    assert "secret" not in str(wrapped.value)


async def test_consumer_acks_success_without_another_publish() -> None:
    broker = RecordingBroker()
    consumer = PaymentConsumer(
        RabbitPaymentPublisher(broker, timeout_seconds=5),
        RecordingHandler(),
        max_attempts=5,
    )
    delivery = FakeDelivery()
    await consumer.handle(_envelope().body(), delivery)
    assert delivery.acks == 1
    assert delivery.nacks == []
    assert broker.calls == []


async def test_consumer_schedules_a_persistent_retry_then_acks() -> None:
    broker = RecordingBroker()
    handler = RecordingHandler(error=RuntimeError("gateway down"))
    consumer = PaymentConsumer(
        RabbitPaymentPublisher(broker, timeout_seconds=5),
        handler,
        max_attempts=5,
    )
    delivery = FakeDelivery(headers={ATTEMPT_HEADER: 1})
    await consumer.handle(_envelope().body(), delivery)
    assert delivery.acks == 1
    assert delivery.nacks == []
    call = broker.calls[0]
    assert call["exchange"] is PAYMENTS_RETRY_EXCHANGE
    assert call["kwargs"]["routing_key"] == PAYMENT_RETRY
    assert call["kwargs"]["persist"] is True
    assert call["kwargs"]["expiration"] == timedelta(seconds=10)
    assert call["kwargs"]["headers"][ATTEMPT_HEADER] == 2


async def test_consumer_dead_letters_the_last_attempt_and_poison() -> None:
    broker = RecordingBroker()
    consumer = PaymentConsumer(
        RabbitPaymentPublisher(broker, timeout_seconds=5),
        RecordingHandler(error=RuntimeError("still down")),
        max_attempts=5,
    )
    delivery = FakeDelivery(headers={ATTEMPT_HEADER: 4})
    await consumer.handle(_envelope().body(), delivery)
    assert broker.calls[0]["exchange"] is PAYMENTS_DLX
    assert broker.calls[0]["kwargs"]["routing_key"] == PAYMENT_FAILED
    assert broker.calls[0]["kwargs"]["persist"] is True
    assert delivery.acks == 1

    poison_broker = RecordingBroker()
    poison = PaymentConsumer(
        RabbitPaymentPublisher(poison_broker, timeout_seconds=5),
        RecordingHandler(),
        max_attempts=5,
    )
    poison_delivery = FakeDelivery()
    await poison.handle(["not-an-object"], poison_delivery)
    assert poison_broker.calls[0]["kwargs"]["routing_key"] == PAYMENT_FAILED
    assert poison_broker.calls[0]["message"] == {"invalid_body": True}
    assert poison_delivery.acks == 1


async def test_redelivery_runs_the_handler_and_acks_when_it_succeeds() -> None:
    broker = RecordingBroker()
    handler = RecordingHandler()
    consumer = PaymentConsumer(
        RabbitPaymentPublisher(broker, timeout_seconds=5),
        handler,
        max_attempts=5,
    )
    delivery = FakeDelivery(redelivered=True)
    await consumer.handle(_envelope().body(), delivery)
    assert len(handler.events) == 1
    assert delivery.nacks == []
    assert delivery.acks == 1
    assert broker.calls == []


async def test_redelivery_that_fails_is_retried_without_requeue() -> None:
    broker = RecordingBroker()
    consumer = PaymentConsumer(
        RabbitPaymentPublisher(broker, timeout_seconds=5),
        RecordingHandler(error=RuntimeError("gateway down")),
        max_attempts=5,
    )
    delivery = FakeDelivery(redelivered=True)
    await consumer.handle(_envelope().body(), delivery)
    assert delivery.nacks == []
    assert delivery.acks == 1
    assert broker.calls[0]["kwargs"]["routing_key"] == PAYMENT_RETRY
    assert broker.calls[0]["kwargs"]["headers"][ATTEMPT_HEADER] == 1


async def test_unconfirmed_retry_rejects_without_requeue() -> None:
    broker = RecordingBroker(frame=None)
    consumer = PaymentConsumer(
        RabbitPaymentPublisher(broker, timeout_seconds=5),
        RecordingHandler(error=RuntimeError("down")),
        max_attempts=5,
    )
    delivery = FakeDelivery()
    await consumer.handle(_envelope().body(), delivery)
    assert delivery.acks == 0
    assert delivery.nacks == [False]


async def test_rabbit_delivery_refuses_requeue() -> None:
    message = _FakeMessage()
    delivery = RabbitDelivery(message)  # type: ignore[arg-type]
    with pytest.raises(RuntimeError):
        await delivery.nack(requeue=True)
    assert message.requeue is None


def test_worker_registers_one_manual_consumer_without_connecting() -> None:
    built = build_messaging(make_settings(rabbitmq_prefetch_count=4), RecordingHandler())
    assert built.broker._connection is None
    assert len(built.broker.subscribers) == 1
    subscriber = built.broker.subscribers[0]
    assert subscriber.ack_policy is AckPolicy.MANUAL
    assert subscriber.queue.name == "payments.new"
    assert subscriber.exchange.name == "payments.exchange"


def test_consumer_source_does_not_requeue() -> None:
    source = (ROOT / "app/infrastructure/messaging/rabbitmq/consumers/payment.py").read_text()
    assert "requeue=True" not in source
    assert "requeue=true" not in source


def test_prefetch_must_be_positive() -> None:
    with pytest.raises(ValidationError):
        make_settings(rabbitmq_prefetch_count=0)


class _FakeMessage:
    def __init__(self) -> None:
        self.headers: dict[str, Any] = {}
        self.raw_message = type("Raw", (), {"redelivered": False})()
        self.requeue: bool | None = None

    async def ack(self) -> None:
        return None

    async def nack(self, multiple: bool = False, requeue: bool = True) -> None:
        self.requeue = requeue
