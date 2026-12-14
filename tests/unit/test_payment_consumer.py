import asyncio
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from app.application.interfaces.gateway import GatewayCharge, GatewayOutcome
from app.application.services.create_webhook_delivery import CreateWebhookDeliveryService
from app.application.services.process_payment_created import ProcessPaymentCreatedService
from app.domain.entities.payment import Payment
from app.domain.entities.processed_event import ProcessedEvent
from app.domain.enums.statuses import Currency, PaymentStatus
from app.domain.exceptions.payment import GatewayUnavailable, PaymentNotFound
from app.domain.exceptions.processed_event import DuplicateProcessedEvent
from app.infrastructure.messaging.rabbitmq.consumers.payment import PaymentConsumer
from app.infrastructure.messaging.rabbitmq.consumers.processor import PaymentCreatedProcessor
from app.infrastructure.messaging.rabbitmq.publishers.payment import RabbitPaymentPublisher
from app.infrastructure.messaging.rabbitmq.retry import PoisonMessage
from app.infrastructure.messaging.rabbitmq.schema import PaymentCreatedEnvelope
from app.infrastructure.messaging.rabbitmq.topology import PAYMENT_RETRY, PAYMENTS_RETRY_EXCHANGE
from app.infrastructure.payment_gateway.fake import FakePaymentGateway

ROOT = Path(__file__).resolve().parents[2]
NOW = datetime(2026, 12, 14, 12, 0, tzinfo=UTC)
EVENT_TYPE = "payment.created"


class Store:
    def __init__(self) -> None:
        self.payments: dict[Any, Payment] = {}
        self.events: dict[Any, ProcessedEvent] = {}
        self.deliveries: list[Any] = []
        self.outbox: list[Any] = []
        self.lock = asyncio.Lock()
        self.open_transactions = 0


class _Payments:
    def __init__(self, work: "MemoryWork") -> None:
        self._work = work

    async def get(self, payment_id: Any) -> Payment | None:
        return self._work.store.payments.get(payment_id)

    async def get_for_update(self, payment_id: Any) -> Payment | None:
        await self._work.lock()
        return self._work.store.payments.get(payment_id)

    async def mark_terminal(
        self, payment_id: Any, *, status: PaymentStatus, processed_at: datetime
    ) -> bool:
        payment = self._work.store.payments.get(payment_id)
        if payment is None or payment.status is not PaymentStatus.PENDING:
            return False
        if status is PaymentStatus.SUCCEEDED:
            updated, _event = payment.succeed(processed_at)
        else:
            updated, _event = payment.fail(processed_at, reason="stored")
        self._work.store.payments[payment_id] = updated
        return True


class _Events:
    def __init__(self, work: "MemoryWork") -> None:
        self._work = work

    async def get(self, event_id: Any) -> ProcessedEvent | None:
        return self._work.store.events.get(event_id)

    async def add(self, event: ProcessedEvent) -> None:
        if event.event_id in self._work.store.events:
            raise DuplicateProcessedEvent("event was already processed")
        self._work.store.events[event.event_id] = event


class _Append:
    def __init__(self, work: "MemoryWork", name: str) -> None:
        self._work = work
        self._name = name

    async def add(self, item: Any) -> None:
        getattr(self._work.store, self._name).append(item)


class MemoryWork:
    def __init__(self, store: Store, factory: "Factory") -> None:
        self.store = store
        self.factory = factory
        self.payments = _Payments(self)
        self.processed_events = _Events(self)
        self.webhook_deliveries = _Append(self, "deliveries")
        self.outbox = _Append(self, "outbox")
        self._held = False
        self._committed = False
        self._snapshot: tuple[Any, ...] | None = None

    async def lock(self) -> None:
        if self._held:
            return
        await self.store.lock.acquire()
        self._held = True
        self._snapshot = (
            dict(self.store.payments),
            dict(self.store.events),
            list(self.store.deliveries),
            list(self.store.outbox),
        )

    async def __aenter__(self) -> "MemoryWork":
        self.store.open_transactions += 1
        return self

    async def __aexit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self.store.open_transactions -= 1
        if not self._committed and self._snapshot is not None:
            payments, events, deliveries, outbox = self._snapshot
            self.store.payments = payments
            self.store.events = events
            self.store.deliveries = deliveries
            self.store.outbox = outbox
        if self._held:
            self.store.lock.release()
            self._held = False

    async def commit(self) -> None:
        if self.factory.crash_commits > 0:
            self.factory.crash_commits -= 1
            raise RuntimeError("crash before commit")
        self._committed = True

    async def rollback(self) -> None:
        self._committed = False


class Factory:
    def __init__(self, store: Store) -> None:
        self.store = store
        self.crash_commits = 0

    def __call__(self) -> MemoryWork:
        return MemoryWork(self.store, self)


class Clock:
    def now(self) -> datetime:
        return NOW


class ScriptedGateway:
    def __init__(self, store: Store, outcomes: list[GatewayOutcome]) -> None:
        self.store = store
        self.outcomes = list(outcomes)
        self.calls = 0
        self.charged_while_open = False

    async def charge(self, payment: Payment) -> GatewayCharge:
        self.calls += 1
        if self.store.open_transactions != 0:
            self.charged_while_open = True
        outcome = self.outcomes.pop(0)
        reason = None if outcome is not GatewayOutcome.FAILED else "gateway declined the payment"
        return GatewayCharge(outcome, failure_reason=reason)


class BarrierGateway:
    def __init__(self, store: Store) -> None:
        self.store = store
        self.calls = 0
        self._entered = 0
        self._release = asyncio.Event()
        self.charged_while_open = False

    async def charge(self, payment: Payment) -> GatewayCharge:
        self.calls += 1
        if self.store.open_transactions != 0:
            self.charged_while_open = True
        self._entered += 1
        if self._entered == 2:
            self._release.set()
        else:
            await self._release.wait()
        return GatewayCharge(GatewayOutcome.SUCCEEDED)


class Sequence:
    def __init__(self, values: list[float]) -> None:
        self._values = iter(values)

    def random(self) -> float:
        return next(self._values)


def _payment(**overrides: object) -> Payment:
    values: dict[str, object] = {
        "id": uuid4(),
        "amount": Decimal("10.50"),
        "currency": Currency.RUB,
        "description": "Order",
        "metadata": {"order": "1"},
        "status": PaymentStatus.PENDING,
        "api_key_hash": "a" * 64,
        "idempotency_key": "key-1",
        "request_hash": "b" * 64,
        "webhook_url": "https://merchant.example/hooks",
        "created_at": NOW - timedelta(seconds=1),
        "processed_at": None,
    }
    values.update(overrides)
    return Payment(**values)  # type: ignore[arg-type]


def _service(factory: Factory, gateway: object) -> ProcessPaymentCreatedService:
    return ProcessPaymentCreatedService(
        factory,
        gateway,  # type: ignore[arg-type]
        Clock(),
        CreateWebhookDeliveryService(),
    )


def _envelope(payment: Payment, event_id: Any | None = None) -> PaymentCreatedEnvelope:
    return PaymentCreatedEnvelope(
        event_id=event_id or uuid4(),
        event_type="payment.created",
        payment_id=payment.id,
        occurred_at=NOW,
        correlation_id=payment.id,
        payload={
            "payment_id": str(payment.id),
            "amount": "10.50",
            "currency": "RUB",
            "occurred_at": NOW.isoformat(),
        },
    )


async def test_success_commits_status_webhook_and_event_outside_the_gateway() -> None:
    store = Store()
    payment = _payment()
    store.payments[payment.id] = payment
    gateway = ScriptedGateway(store, [GatewayOutcome.SUCCEEDED])
    service = _service(Factory(store), gateway)

    result = await service.execute(event_id=uuid4(), payment_id=payment.id, event_type=EVENT_TYPE)

    assert result.status is PaymentStatus.SUCCEEDED
    assert gateway.calls == 1
    assert gateway.charged_while_open is False
    assert len(store.events) == 1
    assert len(store.deliveries) == 1
    assert len(store.outbox) == 1
    assert store.deliveries[0].payload["status"] == "succeeded"


async def test_decline_is_a_terminal_failure_not_a_retry() -> None:
    store = Store()
    payment = _payment()
    store.payments[payment.id] = payment
    gateway = ScriptedGateway(store, [GatewayOutcome.FAILED])
    result = await _service(Factory(store), gateway).execute(
        event_id=uuid4(), payment_id=payment.id, event_type=EVENT_TYPE
    )
    assert result.status is PaymentStatus.FAILED
    assert store.deliveries[0].payload["event_type"] == "payment.failed"
    assert store.deliveries[0].payload["event_id"] == str(store.deliveries[0].event_id)
    assert len(store.events) == 1


async def test_unavailable_leaves_the_payment_pending() -> None:
    store = Store()
    payment = _payment()
    store.payments[payment.id] = payment
    gateway = ScriptedGateway(store, [GatewayOutcome.UNAVAILABLE])
    with pytest.raises(GatewayUnavailable):
        await _service(Factory(store), gateway).execute(
            event_id=uuid4(), payment_id=payment.id, event_type=EVENT_TYPE
        )
    assert store.payments[payment.id].status is PaymentStatus.PENDING
    assert store.events == {}
    assert store.deliveries == []


async def test_repeat_of_the_same_event_does_not_charge_or_add_a_webhook() -> None:
    store = Store()
    payment = _payment()
    store.payments[payment.id] = payment
    gateway = ScriptedGateway(store, [GatewayOutcome.SUCCEEDED, GatewayOutcome.FAILED])
    service = _service(Factory(store), gateway)
    event_id = uuid4()
    first = await service.execute(event_id=event_id, payment_id=payment.id, event_type=EVENT_TYPE)
    second = await service.execute(event_id=event_id, payment_id=payment.id, event_type=EVENT_TYPE)
    assert first.status is PaymentStatus.SUCCEEDED
    assert second.status is PaymentStatus.SUCCEEDED
    assert gateway.calls == 1
    assert len(store.deliveries) == 1
    assert len(store.events) == 1


async def test_terminal_payment_records_the_event_without_a_charge() -> None:
    store = Store()
    payment = _payment(
        status=PaymentStatus.FAILED,
        processed_at=NOW,
    )
    store.payments[payment.id] = payment
    gateway = ScriptedGateway(store, [GatewayOutcome.SUCCEEDED])
    result = await _service(Factory(store), gateway).execute(
        event_id=uuid4(), payment_id=payment.id, event_type=EVENT_TYPE
    )
    assert result.status is PaymentStatus.FAILED
    assert gateway.calls == 0
    assert len(store.events) == 1
    assert store.deliveries == []


async def test_payment_without_webhook_still_commits_the_status() -> None:
    store = Store()
    payment = _payment(webhook_url=None)
    store.payments[payment.id] = payment
    await _service(Factory(store), ScriptedGateway(store, [GatewayOutcome.SUCCEEDED])).execute(
        event_id=uuid4(), payment_id=payment.id, event_type=EVENT_TYPE
    )
    assert store.payments[payment.id].status is PaymentStatus.SUCCEEDED
    assert store.deliveries == []
    assert len(store.events) == 1


async def test_crash_during_processing_rolls_nothing_forward() -> None:
    store = Store()
    payment = _payment()
    store.payments[payment.id] = payment

    class Exploding:
        def __init__(self) -> None:
            self.calls = 0

        async def charge(self, payment: Payment) -> GatewayCharge:
            self.calls += 1
            if store.open_transactions != 0:
                raise AssertionError("gateway ran inside a transaction")
            raise RuntimeError("crash during processing")

    gateway = Exploding()
    with pytest.raises(RuntimeError, match="crash during processing"):
        await _service(Factory(store), gateway).execute(
            event_id=uuid4(), payment_id=payment.id, event_type=EVENT_TYPE
        )
    assert store.payments[payment.id].status is PaymentStatus.PENDING
    assert store.events == {}
    assert store.deliveries == []


async def test_crash_after_gateway_and_before_commit_discards_the_effect() -> None:
    store = Store()
    payment = _payment()
    store.payments[payment.id] = payment
    factory = Factory(store)
    factory.crash_commits = 1
    gateway = ScriptedGateway(store, [GatewayOutcome.SUCCEEDED, GatewayOutcome.FAILED])
    service = _service(factory, gateway)
    event_id = uuid4()
    with pytest.raises(RuntimeError, match="crash before commit"):
        await service.execute(event_id=event_id, payment_id=payment.id, event_type=EVENT_TYPE)
    assert store.payments[payment.id].status is PaymentStatus.PENDING
    assert store.events == {}
    assert store.deliveries == []

    result = await service.execute(event_id=event_id, payment_id=payment.id, event_type=EVENT_TYPE)
    assert result.status is PaymentStatus.FAILED
    assert gateway.calls == 2
    assert len(store.events) == 1
    assert len(store.deliveries) == 1


async def test_crash_after_commit_and_before_ack_keeps_the_result() -> None:
    store = Store()
    payment = _payment()
    store.payments[payment.id] = payment
    gateway = ScriptedGateway(store, [GatewayOutcome.SUCCEEDED, GatewayOutcome.FAILED])
    service = _service(Factory(store), gateway)
    event = _envelope(payment)

    class Handler:
        def __init__(self) -> None:
            self.calls = 0

        async def handle(self, incoming: PaymentCreatedEnvelope) -> None:
            await service.execute(
                event_id=incoming.event_id,
                payment_id=incoming.payment_id,
                event_type=incoming.event_type,
            )
            self.calls += 1
            if self.calls == 1:
                raise RuntimeError("crash before ack")

    from tests.unit.test_rabbitmq import FakeDelivery, RecordingBroker

    broker = RecordingBroker()
    consumer = PaymentConsumer(
        RabbitPaymentPublisher(broker, timeout_seconds=5),
        Handler(),
        max_attempts=5,
    )
    first = FakeDelivery()
    await consumer.handle(event.body(), first)
    assert first.acks == 1
    assert broker.calls[0]["exchange"] is PAYMENTS_RETRY_EXCHANGE
    assert store.payments[payment.id].status is PaymentStatus.SUCCEEDED

    second = FakeDelivery(redelivered=True)
    await consumer.handle(event.body(), second)
    assert second.acks == 1
    assert len(broker.calls) == 1
    assert gateway.calls == 1
    assert store.payments[payment.id].status is PaymentStatus.SUCCEEDED
    assert len(store.deliveries) == 1
    assert len(store.events) == 1


async def test_two_consumers_apply_one_payment_once() -> None:
    store = Store()
    payment = _payment()
    store.payments[payment.id] = payment
    gateway = BarrierGateway(store)
    service = _service(Factory(store), gateway)
    event_id = uuid4()
    first, second = await asyncio.gather(
        service.execute(event_id=event_id, payment_id=payment.id, event_type=EVENT_TYPE),
        service.execute(event_id=event_id, payment_id=payment.id, event_type=EVENT_TYPE),
    )
    assert first.status is PaymentStatus.SUCCEEDED
    assert second.status is PaymentStatus.SUCCEEDED
    assert gateway.calls == 2
    assert gateway.charged_while_open is False
    assert len(store.events) == 1
    assert len(store.deliveries) == 1
    assert store.payments[payment.id].status is PaymentStatus.SUCCEEDED


async def test_missing_payment_is_poison_and_a_mismatch_does_not_charge() -> None:
    store = Store()
    payment = _payment()
    store.payments[payment.id] = payment
    gateway = ScriptedGateway(store, [GatewayOutcome.SUCCEEDED])
    processor = PaymentCreatedProcessor(_service(Factory(store), gateway))
    missing = _envelope(payment)
    missing = missing.model_copy(update={"payment_id": uuid4()})
    with pytest.raises(PoisonMessage, match="payment_id_mismatch"):
        await processor.handle(missing)
    assert gateway.calls == 0

    empty = Store()
    processor = PaymentCreatedProcessor(
        _service(Factory(empty), ScriptedGateway(empty, [GatewayOutcome.SUCCEEDED]))
    )
    with pytest.raises(PoisonMessage, match="payment_not_found"):
        await processor.handle(_envelope(_payment()))


async def test_missing_payment_from_the_service_is_payment_not_found() -> None:
    store = Store()
    service = _service(Factory(store), ScriptedGateway(store, []))
    with pytest.raises(PaymentNotFound):
        await service.execute(event_id=uuid4(), payment_id=uuid4(), event_type=EVENT_TYPE)


def test_fake_gateway_is_not_wired_into_the_consumer() -> None:
    processor = (ROOT / "app/infrastructure/messaging/rabbitmq/consumers/processor.py").read_text()
    fake = (ROOT / "app/infrastructure/payment_gateway/fake.py").read_text()
    imported = [line for line in processor.splitlines() if line.startswith(("import ", "from "))]
    assert all("FakePaymentGateway" not in line for line in imported)
    assert "faststream" not in fake
    assert "PaymentConsumer" not in fake
    assert "ProcessPaymentCreatedService" not in fake


async def test_fake_gateway_waits_and_splits_outcomes() -> None:
    payment = _payment()
    delays: list[float] = []

    async def sleep(delay: float) -> None:
        delays.append(delay)

    edges = FakePaymentGateway(rng=Sequence([0.0, 0.0, 0.999, 0.9]), sleep=sleep)
    assert (await edges.charge(payment)).outcome is GatewayOutcome.SUCCEEDED
    assert (await edges.charge(payment)).outcome is GatewayOutcome.FAILED
    assert delays == [2.0, 2.0 + 0.999 * 3.0]

    import random

    rng = random.Random(1)
    sample = FakePaymentGateway(rng=rng, sleep=sleep)
    outcomes = [(await sample.charge(payment)).outcome for _ in range(2000)]
    succeeded = sum(item is GatewayOutcome.SUCCEEDED for item in outcomes)
    assert 1700 <= succeeded <= 1900
    assert all(2.0 <= delay < 5.0 for delay in delays)


def test_retry_route_constant_is_the_one_used_after_a_crash() -> None:
    assert PAYMENT_RETRY == "payment.retry"
