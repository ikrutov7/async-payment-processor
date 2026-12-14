import asyncio
import os
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import pytest
from pydantic import SecretStr
from sqlalchemy import text

from app.application.interfaces.gateway import GatewayCharge, GatewayOutcome
from app.application.services.create_webhook_delivery import CreateWebhookDeliveryService
from app.application.services.process_payment_created import ProcessPaymentCreatedService
from app.core.config import Settings
from app.domain.entities.payment import Payment
from app.domain.entities.processed_event import ProcessedEvent
from app.domain.enums.statuses import Currency, PaymentStatus
from app.domain.exceptions.processed_event import DuplicateProcessedEvent
from app.infrastructure.clock import SystemClock
from app.infrastructure.database.session import create_database_engine, create_session_factory
from app.infrastructure.database.unit_of_work import SqlAlchemyUnitOfWork

pytestmark = pytest.mark.integration

EVENT_TYPE = "payment.created"


def _payment(**overrides: object) -> Payment:
    now = datetime.now(UTC)
    values: dict[str, object] = {
        "id": uuid4(),
        "amount": Decimal("15.00"),
        "currency": Currency.USD,
        "description": "Consumer order",
        "metadata": {"order": "consumer"},
        "status": PaymentStatus.PENDING,
        "api_key_hash": "c" * 64,
        "idempotency_key": f"consumer-{uuid4()}",
        "request_hash": "d" * 64,
        "webhook_url": "https://merchant.example/hooks",
        "created_at": now - timedelta(seconds=1),
        "processed_at": None,
    }
    values.update(overrides)
    return Payment(**values)  # type: ignore[arg-type]


@pytest.fixture(scope="module")
def database_url() -> str:
    if os.environ.get("RUN_INTEGRATION") != "1":
        pytest.skip("set RUN_INTEGRATION=1 to run database tests")
    url = os.environ.get("DATABASE_URL")
    if not url:
        pytest.skip("DATABASE_URL is required")
    return url


@pytest.fixture(scope="module", autouse=True)
def upgraded_schema(database_url: str) -> None:
    alembic = Path(sys.executable).with_name("alembic")
    env = {
        **os.environ,
        "DATABASE_URL": database_url,
        "ENVIRONMENT": "test",
        "API_KEY_PEPPER": "test-pepper",
    }
    upgrade = subprocess.run(
        [str(alembic), "upgrade", "head"],
        check=False,
        capture_output=True,
        text=True,
        env=env,
    )
    assert upgrade.returncode == 0, upgrade.stderr
    check = subprocess.run(
        [str(alembic), "check"],
        check=False,
        capture_output=True,
        text=True,
        env=env,
    )
    assert check.returncode == 0, check.stdout + check.stderr


@pytest.fixture
def integration_settings(database_url: str) -> Settings:
    return Settings(
        environment="test",
        log_level="ERROR",
        database_url=database_url,
        api_key_pepper=SecretStr("test-pepper"),
        db_connect_timeout_seconds=3,
        _env_file=None,
    )


@pytest.fixture
async def session_factory(integration_settings: Settings):
    engine = create_database_engine(integration_settings)
    factory = create_session_factory(engine)
    try:
        yield factory
    finally:
        await engine.dispose()


class _Crash:
    def __init__(self, inner: SqlAlchemyUnitOfWork, *, crash: bool) -> None:
        self._inner = inner
        self._crash = crash

    async def __aenter__(self) -> "_Crash":
        await self._inner.__aenter__()
        return self

    async def __aexit__(self, exc_type: object, exc: object, traceback: object) -> None:
        await self._inner.__aexit__(exc_type, exc, traceback)  # type: ignore[arg-type]

    async def commit(self) -> None:
        if self._crash:
            raise RuntimeError("crash before commit")
        await self._inner.commit()

    def __getattr__(self, name: str) -> object:
        return getattr(self._inner, name)


class _Gateway:
    def __init__(self, outcomes: list[GatewayOutcome]) -> None:
        self.outcomes = list(outcomes)
        self.calls = 0

    async def charge(self, payment: Payment) -> GatewayCharge:
        self.calls += 1
        outcome = self.outcomes.pop(0)
        reason = None if outcome is not GatewayOutcome.FAILED else "gateway declined the payment"
        return GatewayCharge(outcome, failure_reason=reason)


class _Barrier:
    def __init__(self) -> None:
        self.calls = 0
        self._release = asyncio.Event()

    async def charge(self, payment: Payment) -> GatewayCharge:
        self.calls += 1
        if self.calls == 2:
            self._release.set()
        else:
            await asyncio.wait_for(self._release.wait(), timeout=5)
        return GatewayCharge(GatewayOutcome.SUCCEEDED)


def _service(
    session_factory, gateway: object, *, crash: bool = False
) -> ProcessPaymentCreatedService:
    def factory() -> _Crash:
        return _Crash(SqlAlchemyUnitOfWork(session_factory), crash=crash)

    return ProcessPaymentCreatedService(
        factory,  # type: ignore[arg-type]
        gateway,  # type: ignore[arg-type]
        SystemClock(),
        CreateWebhookDeliveryService(),
    )


async def _save(session_factory, payment: Payment) -> None:
    async with SqlAlchemyUnitOfWork(session_factory) as unit_of_work:
        assert unit_of_work.payments is not None
        await unit_of_work.payments.add(payment)
        await unit_of_work.commit()


async def _stored(session_factory, payment_id):
    async with SqlAlchemyUnitOfWork(session_factory) as unit_of_work:
        assert unit_of_work.payments is not None
        return await unit_of_work.payments.get(payment_id)


async def _counts(session_factory, payment_id) -> tuple[int, int]:
    async with session_factory() as session:
        events = await session.scalar(
            text("SELECT count(*) FROM processed_events WHERE payment_id = :id"),
            {"id": payment_id},
        )
        deliveries = await session.scalar(
            text("SELECT count(*) FROM webhook_deliveries WHERE payment_id = :id"),
            {"id": payment_id},
        )
    return int(events), int(deliveries)


async def test_duplicate_event_id_is_rejected(session_factory) -> None:
    payment = _payment()
    await _save(session_factory, payment)
    event = ProcessedEvent(
        event_id=uuid4(),
        payment_id=payment.id,
        event_type=EVENT_TYPE,
        processed_at=datetime.now(UTC),
    )
    async with SqlAlchemyUnitOfWork(session_factory) as unit_of_work:
        assert unit_of_work.processed_events is not None
        await unit_of_work.processed_events.add(event)
        await unit_of_work.commit()
    async with SqlAlchemyUnitOfWork(session_factory) as unit_of_work:
        assert unit_of_work.processed_events is not None
        with pytest.raises(DuplicateProcessedEvent):
            await unit_of_work.processed_events.add(event)


async def test_row_lock_waits_for_the_first_transaction(session_factory) -> None:
    payment = _payment()
    await _save(session_factory, payment)
    async with SqlAlchemyUnitOfWork(session_factory) as first:
        assert first.payments is not None
        assert await first.payments.get_for_update(payment.id) is not None
        started = asyncio.Event()

        async def waiter() -> None:
            async with SqlAlchemyUnitOfWork(session_factory) as second:
                assert second.payments is not None
                started.set()
                await second.payments.get_for_update(payment.id)

        task = asyncio.create_task(waiter())
        await asyncio.wait_for(started.wait(), timeout=2)
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(asyncio.shield(task), timeout=0.3)
        await first.commit()
        await asyncio.wait_for(task, timeout=2)


async def test_committed_result_survives_a_second_delivery(session_factory) -> None:
    payment = _payment()
    await _save(session_factory, payment)
    gateway = _Gateway([GatewayOutcome.SUCCEEDED, GatewayOutcome.FAILED])
    service = _service(session_factory, gateway)
    event_id = uuid4()
    first = await service.execute(event_id=event_id, payment_id=payment.id, event_type=EVENT_TYPE)
    second = await service.execute(event_id=event_id, payment_id=payment.id, event_type=EVENT_TYPE)
    stored = await _stored(session_factory, payment.id)
    events, deliveries = await _counts(session_factory, payment.id)
    assert first.status is PaymentStatus.SUCCEEDED
    assert second.status is PaymentStatus.SUCCEEDED
    assert stored is not None and stored.status is PaymentStatus.SUCCEEDED
    assert gateway.calls == 1
    assert events == 1
    assert deliveries == 1


async def test_crash_before_commit_keeps_the_payment_pending(session_factory) -> None:
    payment = _payment()
    await _save(session_factory, payment)
    gateway = _Gateway([GatewayOutcome.SUCCEEDED, GatewayOutcome.FAILED])
    event_id = uuid4()
    crashing = _service(session_factory, gateway, crash=True)
    with pytest.raises(RuntimeError, match="crash before commit"):
        await crashing.execute(event_id=event_id, payment_id=payment.id, event_type=EVENT_TYPE)
    stored = await _stored(session_factory, payment.id)
    events, deliveries = await _counts(session_factory, payment.id)
    assert stored is not None and stored.status is PaymentStatus.PENDING
    assert events == 0
    assert deliveries == 0

    finished = await _service(session_factory, gateway).execute(
        event_id=event_id, payment_id=payment.id, event_type=EVENT_TYPE
    )
    stored = await _stored(session_factory, payment.id)
    events, deliveries = await _counts(session_factory, payment.id)
    assert finished.status is PaymentStatus.FAILED
    assert stored is not None and stored.status is PaymentStatus.FAILED
    assert gateway.calls == 2
    assert events == 1
    assert deliveries == 1


async def test_two_consumers_commit_one_effect(session_factory) -> None:
    payment = _payment()
    await _save(session_factory, payment)
    gateway = _Barrier()
    service = _service(session_factory, gateway)
    event_id = uuid4()
    first, second = await asyncio.gather(
        service.execute(event_id=event_id, payment_id=payment.id, event_type=EVENT_TYPE),
        service.execute(event_id=event_id, payment_id=payment.id, event_type=EVENT_TYPE),
    )
    stored = await _stored(session_factory, payment.id)
    events, deliveries = await _counts(session_factory, payment.id)
    assert first.status is PaymentStatus.SUCCEEDED
    assert second.status is PaymentStatus.SUCCEEDED
    assert stored is not None and stored.status is PaymentStatus.SUCCEEDED
    assert gateway.calls == 2
    assert events == 1
    assert deliveries == 1
