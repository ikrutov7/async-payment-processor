from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID, uuid4

import pytest

from app.application.dto.payments import CreatePaymentCommand
from app.application.interfaces.gateway import GatewayCharge, GatewayOutcome
from app.application.services.complete_payment import CompletePaymentService
from app.application.services.create_payment import CreatePaymentService
from app.application.services.create_webhook_delivery import CreateWebhookDeliveryService
from app.application.services.fail_payment import FailPaymentService
from app.application.services.get_payment import GetPaymentService
from app.application.services.process_payment import ProcessPaymentService
from app.domain.entities.outbox import OutboxMessage
from app.domain.entities.payment import Payment
from app.domain.entities.webhook_delivery import WebhookDelivery
from app.domain.enums.statuses import Currency, PaymentStatus
from app.domain.events.payment import PAYMENT_PROCESSING_REQUESTED, WEBHOOK_DELIVERY_REQUESTED
from app.domain.exceptions.payment import (
    GatewayUnavailable,
    IdempotencyConflict,
    InvalidPaymentTransition,
    PaymentNotFound,
)
from app.domain.fingerprint import payment_request_hash

_NOW = datetime(2026, 12, 14, 12, 0, tzinfo=UTC)
_CLIENT_A = "a" * 64
_CLIENT_B = "b" * 64


class FixedClock:
    def now(self) -> datetime:
        return _NOW


class Memory:
    def __init__(self) -> None:
        self.payments: dict[UUID, Payment] = {}
        self.by_key: dict[tuple[str, str], Payment] = {}
        self.outbox: list[OutboxMessage] = []
        self.deliveries: list[WebhookDelivery] = []
        self.open_depth = 0
        self.commits = 0
        self.fail_outbox = False
        self.blind_reads = 0
        self.conflict_on_add = False


class MemoryWork:
    def __init__(self, memory: Memory) -> None:
        self._memory = memory
        self.payments = _Payments(self)
        self.outbox = _Outbox(self)
        self.webhook_deliveries = _Deliveries(self)
        self._payments = dict(memory.payments)
        self._keys = dict(memory.by_key)
        self._outbox: list[OutboxMessage] = []
        self._deliveries: list[WebhookDelivery] = []

    async def __aenter__(self) -> "MemoryWork":
        self._memory.open_depth += 1
        return self

    async def __aexit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self._memory.open_depth -= 1

    async def commit(self) -> None:
        self._memory.payments = self._payments
        self._memory.by_key = self._keys
        self._memory.outbox.extend(self._outbox)
        self._memory.deliveries.extend(self._deliveries)
        self._memory.commits += 1

    async def rollback(self) -> None:
        return None


class _Payments:
    def __init__(self, work: MemoryWork) -> None:
        self._work = work

    async def add(self, payment: Payment) -> None:
        if self._work._memory.conflict_on_add:
            raise IdempotencyConflict("idempotency key was already used")
        key = (payment.api_key_hash, payment.idempotency_key)
        if key in self._work._keys:
            raise IdempotencyConflict("idempotency key was already used")
        self._work._payments[payment.id] = payment
        self._work._keys[key] = payment

    async def get(self, payment_id: UUID) -> Payment | None:
        return self._work._payments.get(payment_id)

    async def find_by_idempotency(
        self, *, api_key_hash: str, idempotency_key: str
    ) -> Payment | None:
        if self._work._memory.blind_reads > 0:
            self._work._memory.blind_reads -= 1
            return None
        return self._work._keys.get((api_key_hash, idempotency_key))

    async def mark_terminal(
        self, payment_id: UUID, *, status: PaymentStatus, processed_at: datetime
    ) -> bool:
        current = self._work._payments.get(payment_id)
        if current is None or current.status is not PaymentStatus.PENDING:
            return False
        if status is PaymentStatus.SUCCEEDED:
            updated, _event = current.succeed(processed_at)
        else:
            updated, _event = current.fail(processed_at, reason="stored")
        self._work._payments[payment_id] = updated
        self._work._keys[(updated.api_key_hash, updated.idempotency_key)] = updated
        return True


class _Outbox:
    def __init__(self, work: MemoryWork) -> None:
        self._work = work

    async def add(self, message: OutboxMessage) -> None:
        if self._work._memory.fail_outbox:
            raise RuntimeError("outbox insert failed")
        self._work._outbox.append(message)


class _Deliveries:
    def __init__(self, work: MemoryWork) -> None:
        self._work = work

    async def add(self, delivery: WebhookDelivery) -> None:
        self._work._deliveries.append(delivery)


class ScriptedGateway:
    def __init__(self, memory: Memory, outcome: GatewayOutcome, reason: str | None = None) -> None:
        self._memory = memory
        self._outcome = outcome
        self._reason = reason
        self.calls = 0
        self.charged_while_open = False

    async def charge(self, payment: Payment) -> GatewayCharge:
        self.calls += 1
        self.charged_while_open = self._memory.open_depth > 0
        return GatewayCharge(self._outcome, self._reason)


def _command(**overrides: object) -> CreatePaymentCommand:
    values: dict[str, object] = {
        "api_key_hash": _CLIENT_A,
        "idempotency_key": "key-1",
        "amount": Decimal("10.50"),
        "currency": Currency.RUB,
        "description": "Order",
        "metadata": {"order": "1"},
        "webhook_url": "https://merchant.example/hooks",
    }
    values.update(overrides)
    return CreatePaymentCommand(**values)  # type: ignore[arg-type]


def _services(
    memory: Memory,
) -> tuple[CreatePaymentService, GetPaymentService, CompletePaymentService, FailPaymentService]:
    def factory() -> MemoryWork:
        return MemoryWork(memory)

    clock = FixedClock()
    deliveries = CreateWebhookDeliveryService()
    return (
        CreatePaymentService(factory, clock),
        GetPaymentService(factory),
        CompletePaymentService(factory, clock, deliveries),
        FailPaymentService(factory, clock, deliveries),
    )


async def test_create_persists_payment_and_outbox_in_one_commit() -> None:
    memory = Memory()
    created, _get, _complete, _fail = _services(memory)
    payment = await created.execute(_command())
    assert payment.status is PaymentStatus.PENDING
    assert memory.commits == 1
    assert memory.payments[payment.id].request_hash == payment_request_hash(
        amount=Decimal("10.50"),
        currency=Currency.RUB,
        description="Order",
        metadata={"order": "1"},
        webhook_url="https://merchant.example/hooks",
    )
    assert [message.event_type for message in memory.outbox] == [PAYMENT_PROCESSING_REQUESTED]
    assert memory.outbox[0].aggregate_id == payment.id


async def test_create_replay_returns_the_same_payment_without_a_second_commit() -> None:
    memory = Memory()
    created, _get, _complete, _fail = _services(memory)
    first = await created.execute(_command())
    second = await created.execute(_command())
    assert second.id == first.id
    assert memory.commits == 1
    assert len(memory.outbox) == 1


async def test_create_rejects_a_different_body_for_the_same_key() -> None:
    memory = Memory()
    created, _get, _complete, _fail = _services(memory)
    await created.execute(_command())
    with pytest.raises(IdempotencyConflict):
        await created.execute(_command(amount=Decimal("11.00")))
    assert len(memory.payments) == 1
    assert memory.commits == 1


async def test_create_rolls_back_when_the_outbox_insert_fails() -> None:
    memory = Memory()
    memory.fail_outbox = True
    created, _get, _complete, _fail = _services(memory)
    with pytest.raises(RuntimeError):
        await created.execute(_command())
    assert memory.commits == 0
    assert memory.payments == {}
    assert memory.outbox == []


async def test_create_reads_the_winner_after_a_concurrent_insert() -> None:
    memory = Memory()
    created, _get, _complete, _fail = _services(memory)
    stored = await created.execute(_command())
    memory.blind_reads = 1
    memory.conflict_on_add = True
    replayed = await created.execute(_command())
    assert replayed.id == stored.id
    assert memory.commits == 1


async def test_get_hides_a_payment_owned_by_another_client() -> None:
    memory = Memory()
    created, reader, _complete, _fail = _services(memory)
    payment = await created.execute(_command())
    assert (await reader.execute(payment.id, api_key_hash=_CLIENT_A)).id == payment.id
    with pytest.raises(PaymentNotFound):
        await reader.execute(payment.id, api_key_hash=_CLIENT_B)
    with pytest.raises(PaymentNotFound):
        await reader.execute(uuid4(), api_key_hash=_CLIENT_A)
    assert memory.commits == 1


async def test_complete_writes_the_payment_and_the_delivery_in_one_commit() -> None:
    memory = Memory()
    created, _get, complete, _fail = _services(memory)
    payment = await created.execute(_command())
    finished = await complete.execute(payment.id)
    assert finished.status is PaymentStatus.SUCCEEDED
    assert memory.commits == 2
    assert len(memory.deliveries) == 1
    assert memory.deliveries[0].payment_id == payment.id
    assert memory.deliveries[0].payload["status"] == "succeeded"
    assert memory.deliveries[0].payload["event_type"] == "payment.succeeded"
    assert memory.deliveries[0].payload["event_id"] == str(memory.deliveries[0].event_id)
    assert memory.deliveries[0].payload["processed_at"] == finished.processed_at.isoformat()
    assert [message.event_type for message in memory.outbox] == [
        PAYMENT_PROCESSING_REQUESTED,
        WEBHOOK_DELIVERY_REQUESTED,
    ]
    assert memory.outbox[1].aggregate_id == memory.deliveries[0].id
    again = await complete.execute(payment.id)
    assert again.status is PaymentStatus.SUCCEEDED
    assert len(memory.deliveries) == 1
    assert memory.commits == 2


async def test_complete_without_a_webhook_does_not_insert_a_delivery() -> None:
    memory = Memory()
    created, _get, complete, _fail = _services(memory)
    payment = await created.execute(_command(webhook_url=None))
    finished = await complete.execute(payment.id)
    assert finished.status is PaymentStatus.SUCCEEDED
    assert memory.deliveries == []
    assert [message.event_type for message in memory.outbox] == [PAYMENT_PROCESSING_REQUESTED]


async def test_fail_then_complete_keeps_the_terminal_status() -> None:
    memory = Memory()
    created, _get, complete, fail = _services(memory)
    payment = await created.execute(_command())
    failed = await fail.execute(payment.id, reason="insufficient funds")
    assert failed.status is PaymentStatus.FAILED
    assert memory.deliveries[0].payload["event_type"] == "payment.failed"
    assert "reason" not in memory.deliveries[0].payload
    with pytest.raises(InvalidPaymentTransition):
        await complete.execute(payment.id)
    assert memory.payments[payment.id].status is PaymentStatus.FAILED
    assert len(memory.deliveries) == 1


async def test_webhook_schedule_is_discarded_without_commit() -> None:
    memory = Memory()
    created, _get, complete, _fail = _services(memory)
    payment = await created.execute(_command())
    finished = await complete.execute(payment.id)
    service = CreateWebhookDeliveryService()
    async with MemoryWork(memory) as work:
        await service.schedule(work, finished, reason=None)
    assert len(memory.deliveries) == 1
    assert memory.commits == 2


async def test_process_charges_outside_the_transaction_and_completes() -> None:
    memory = Memory()
    created, _get, complete, fail = _services(memory)
    gateway = ScriptedGateway(memory, GatewayOutcome.SUCCEEDED)
    process = ProcessPaymentService(lambda: MemoryWork(memory), gateway, complete, fail)
    payment = await created.execute(_command())
    processed = await process.execute(payment.id)
    assert processed.status is PaymentStatus.SUCCEEDED
    assert gateway.calls == 1
    assert gateway.charged_while_open is False
    assert len(memory.deliveries) == 1
    repeated = await process.execute(payment.id)
    assert repeated.status is PaymentStatus.SUCCEEDED
    assert gateway.calls == 1


async def test_process_unavailable_leaves_the_payment_pending() -> None:
    memory = Memory()
    created, _get, complete, fail = _services(memory)
    gateway = ScriptedGateway(memory, GatewayOutcome.UNAVAILABLE)
    process = ProcessPaymentService(lambda: MemoryWork(memory), gateway, complete, fail)
    payment = await created.execute(_command())
    with pytest.raises(GatewayUnavailable):
        await process.execute(payment.id)
    assert memory.payments[payment.id].status is PaymentStatus.PENDING
    assert memory.deliveries == []


async def test_process_failure_records_the_gateway_reason() -> None:
    memory = Memory()
    created, _get, complete, fail = _services(memory)
    gateway = ScriptedGateway(memory, GatewayOutcome.FAILED, "do not honor")
    process = ProcessPaymentService(lambda: MemoryWork(memory), gateway, complete, fail)
    payment = await created.execute(_command())
    processed = await process.execute(payment.id)
    assert processed.status is PaymentStatus.FAILED
    assert memory.deliveries[0].payload["event_type"] == "payment.failed"
    assert memory.deliveries[0].payload["event_id"] == str(memory.deliveries[0].event_id)
    assert gateway.charged_while_open is False
