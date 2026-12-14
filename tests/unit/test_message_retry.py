"""Message retry is the RabbitMQ path. Outbox and webhook retries stay elsewhere."""

from datetime import timedelta
from pathlib import Path

import pytest

from app.domain.exceptions.payment import GatewayUnavailable
from app.infrastructure.messaging.rabbitmq.application import build_messaging
from app.infrastructure.messaging.rabbitmq.consumers.payment import PaymentConsumer
from app.infrastructure.messaging.rabbitmq.publishers.payment import RabbitPaymentPublisher
from app.infrastructure.messaging.rabbitmq.retry import (
    ATTEMPT_HEADER,
    FAILURE_REASON_HEADER,
    PoisonMessage,
    retry_delay,
)
from app.infrastructure.messaging.rabbitmq.topology import (
    PAYMENT_CREATED,
    PAYMENT_FAILED,
    PAYMENT_RETRY,
    PAYMENTS_DLX,
    PAYMENTS_EXCHANGE,
    PAYMENTS_RETRY_EXCHANGE,
)
from tests.conftest import make_settings
from tests.unit.test_rabbitmq import FakeDelivery, RecordingBroker, RecordingHandler, _envelope

ROOT = Path(__file__).resolve().parents[2]
BASE = timedelta(seconds=5)
CAP = timedelta(seconds=30)


def _consumer(
    broker: RecordingBroker,
    handler: RecordingHandler,
    *,
    max_attempts: int = 3,
) -> PaymentConsumer:
    return PaymentConsumer(
        RabbitPaymentPublisher(broker, timeout_seconds=5),
        handler,
        max_attempts=max_attempts,
        retry_base=BASE,
        retry_cap=CAP,
    )


def test_message_retry_is_wired_separately_from_outbox_and_webhooks() -> None:
    built = build_messaging(make_settings(), RecordingHandler())
    assert built.consumer._max_attempts == 3
    assert built.consumer._retry_base == timedelta(seconds=5)
    assert built.consumer._retry_cap == timedelta(seconds=300)

    outbox = (ROOT / "app/application/services/publish_outbox.py").read_text(encoding="utf-8")
    webhook = (ROOT / "app/application/services/deliver_webhooks.py").read_text(encoding="utf-8")
    consumer = (ROOT / "app/infrastructure/messaging/rabbitmq/consumers/payment.py").read_text(
        encoding="utf-8"
    )
    assert "payments.dlq" not in outbox
    assert "payments.dlq" not in webhook
    assert "webhook_deliveries" not in consumer
    assert "next_attempt_at" not in consumer


async def test_transient_error_preserves_identity_and_waits() -> None:
    broker = RecordingBroker()
    envelope = _envelope()
    consumer = _consumer(broker, RecordingHandler(error=GatewayUnavailable("gateway down")))
    delivery = FakeDelivery()

    await consumer.handle(envelope.body(), delivery)

    published = broker.calls[0]
    assert published["exchange"] is PAYMENTS_RETRY_EXCHANGE
    assert published["kwargs"]["routing_key"] == PAYMENT_RETRY
    assert published["kwargs"]["persist"] is True
    assert published["kwargs"]["expiration"] == BASE
    assert published["kwargs"]["headers"][ATTEMPT_HEADER] == 1
    assert published["kwargs"]["message_id"] == str(envelope.event_id)
    assert published["kwargs"]["correlation_id"] == str(envelope.correlation_id)
    assert published["message"]["event_id"] == str(envelope.event_id)
    assert published["message"]["correlation_id"] == str(envelope.correlation_id)
    assert published["message"]["payload"] == envelope.payload
    assert delivery.acks == 1
    assert delivery.nacks == []


async def test_three_transient_failures_land_in_the_dlq() -> None:
    envelope = _envelope()
    body = envelope.body()
    headers: dict[str, int] = {}
    delays = (BASE, BASE * 2)

    for step, delay in enumerate(delays):
        broker = RecordingBroker()
        consumer = _consumer(broker, RecordingHandler(error=RuntimeError("gateway down")))
        delivery = FakeDelivery(headers=headers)
        await consumer.handle(body, delivery)
        published = broker.calls[0]
        assert published["kwargs"]["routing_key"] == PAYMENT_RETRY
        assert published["kwargs"]["expiration"] == delay
        assert published["kwargs"]["headers"][ATTEMPT_HEADER] == step + 1
        assert published["message"]["event_id"] == body["event_id"]
        assert published["message"]["payload"] == body["payload"]
        assert published["kwargs"]["message_id"] == body["event_id"]
        assert published["kwargs"]["correlation_id"] == body["correlation_id"]
        assert delivery.acks == 1
        headers = {ATTEMPT_HEADER: step + 1}

    broker = RecordingBroker()
    consumer = _consumer(broker, RecordingHandler(error=RuntimeError("gateway down")))
    delivery = FakeDelivery(headers={ATTEMPT_HEADER: 2})
    await consumer.handle(body, delivery)
    dead = broker.calls[0]
    assert dead["exchange"] is PAYMENTS_DLX
    assert dead["kwargs"]["routing_key"] == PAYMENT_FAILED
    assert dead["kwargs"]["persist"] is True
    assert dead["kwargs"]["expiration"] is None
    assert dead["kwargs"]["headers"][ATTEMPT_HEADER] == 2
    assert dead["kwargs"]["headers"][FAILURE_REASON_HEADER] == "RuntimeError"
    assert dead["kwargs"]["message_id"] == body["event_id"]
    assert dead["kwargs"]["correlation_id"] == body["correlation_id"]
    assert dead["message"]["event_id"] == body["event_id"]
    assert dead["message"]["correlation_id"] == body["correlation_id"]
    assert dead["message"]["payload"] == body["payload"]
    assert delivery.acks == 1
    assert delivery.nacks == []


async def test_permanent_error_skips_the_retry_queue() -> None:
    broker = RecordingBroker()
    envelope = _envelope()
    consumer = _consumer(
        broker,
        RecordingHandler(error=PoisonMessage("payment_not_found")),
    )
    delivery = FakeDelivery()

    await consumer.handle(envelope.body(), delivery)

    assert len(broker.calls) == 1
    dead = broker.calls[0]
    assert dead["kwargs"]["routing_key"] == PAYMENT_FAILED
    assert dead["kwargs"]["headers"][ATTEMPT_HEADER] == 0
    assert dead["kwargs"]["headers"][FAILURE_REASON_HEADER] == "payment_not_found"
    assert dead["message"]["payload"] == envelope.payload
    assert dead["kwargs"]["message_id"] == str(envelope.event_id)
    assert dead["kwargs"]["correlation_id"] == str(envelope.correlation_id)
    assert delivery.acks == 1


async def test_redelivery_of_a_failed_attempt_uses_the_delay() -> None:
    broker = RecordingBroker()
    envelope = _envelope()
    consumer = _consumer(broker, RecordingHandler(error=GatewayUnavailable("gateway down")))
    delivery = FakeDelivery(redelivered=True)

    await consumer.handle(envelope.body(), delivery)

    assert delivery.nacks == []
    assert delivery.acks == 1
    assert broker.calls[0]["kwargs"]["routing_key"] == PAYMENT_RETRY
    assert broker.calls[0]["kwargs"]["expiration"] == BASE
    assert broker.calls[0]["message"]["event_id"] == str(envelope.event_id)


async def test_restart_resumes_from_the_saved_attempt() -> None:
    envelope = _envelope()
    body = envelope.body()
    first = RecordingBroker()
    await _consumer(first, RecordingHandler(error=RuntimeError("down"))).handle(
        body,
        FakeDelivery(),
    )
    saved = first.calls[0]

    restarted = RecordingBroker()
    await _consumer(restarted, RecordingHandler(error=RuntimeError("down"))).handle(
        saved["message"],
        FakeDelivery(headers=saved["kwargs"]["headers"]),
    )

    resumed = restarted.calls[0]
    assert resumed["kwargs"]["routing_key"] == PAYMENT_RETRY
    assert resumed["kwargs"]["headers"][ATTEMPT_HEADER] == 2
    assert resumed["kwargs"]["expiration"] == BASE * 2
    assert resumed["message"]["event_id"] == body["event_id"]
    assert resumed["message"]["payload"] == body["payload"]
    assert resumed["kwargs"]["correlation_id"] == body["correlation_id"]


async def test_restart_acks_when_the_retried_message_succeeds() -> None:
    envelope = _envelope()
    handler = RecordingHandler()
    broker = RecordingBroker()
    delivery = FakeDelivery(headers={ATTEMPT_HEADER: 1})

    await _consumer(broker, handler).handle(envelope.body(), delivery)

    assert len(handler.events) == 1
    assert handler.events[0].event_id == envelope.event_id
    assert delivery.acks == 1
    assert broker.calls == []


async def test_dead_letter_can_be_replayed_with_a_fresh_attempt() -> None:
    envelope = _envelope()
    dead = RecordingBroker()
    await _consumer(dead, RecordingHandler(error=PoisonMessage("payment_not_found"))).handle(
        envelope.body(),
        FakeDelivery(),
    )
    stored = dead.calls[0]["message"]

    replay = RecordingBroker()
    publisher = RabbitPaymentPublisher(replay, timeout_seconds=5)
    restored = type(envelope).model_validate(stored)
    await publisher.replay_dead_letter(restored)

    call = replay.calls[0]
    assert call["exchange"] is PAYMENTS_EXCHANGE
    assert call["kwargs"]["routing_key"] == PAYMENT_CREATED
    assert call["kwargs"]["headers"] == {ATTEMPT_HEADER: 0}
    assert FAILURE_REASON_HEADER not in call["kwargs"]["headers"]
    assert call["kwargs"]["expiration"] is None
    assert call["kwargs"]["persist"] is True
    assert call["kwargs"]["message_id"] == str(envelope.event_id)
    assert call["kwargs"]["correlation_id"] == str(envelope.correlation_id)
    assert call["message"]["payload"] == envelope.payload

    fresh = RecordingBroker()
    await _consumer(fresh, RecordingHandler()).handle(call["message"], FakeDelivery())
    assert fresh.calls == []


def test_retry_delay_rejects_a_non_positive_attempt() -> None:
    with pytest.raises(ValueError, match="attempt"):
        retry_delay(0, base=BASE, cap=CAP)
