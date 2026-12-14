import asyncio
import os
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
from pydantic import SecretStr

from app.application.interfaces.webhook import WebhookCall
from app.application.services.deliver_webhooks import WebhookDispatcher
from app.core.config import Settings
from app.domain.entities.payment import Payment
from app.domain.entities.webhook_delivery import WebhookDelivery
from app.domain.enums.statuses import Currency, PaymentStatus, WebhookDeliveryStatus
from app.infrastructure.database.session import create_database_engine, create_session_factory
from app.infrastructure.database.unit_of_work import SqlAlchemyUnitOfWork
from app.infrastructure.webhook.client import SystemResolver, WebhookHttpClient

pytestmark = pytest.mark.integration


class Clock:
    def __init__(self) -> None:
        self.now_value = datetime.now(UTC)

    def now(self) -> datetime:
        return self.now_value

    def advance(self, delay: timedelta) -> None:
        self.now_value += delay


class RecordingClient:
    def __init__(self, statuses: list[int] | dict[str, list[int]]) -> None:
        self.statuses = statuses
        self.event_ids: list[str] = []

    async def deliver(self, *, url: str, body: bytes, event_id: str) -> WebhookCall:
        self.event_ids.append(event_id)
        if isinstance(self.statuses, dict):
            status = self.statuses[event_id].pop(0)
        else:
            status = self.statuses.pop(0)
        return WebhookCall(status_code=status)


def _payment() -> Payment:
    now = datetime.now(UTC) - timedelta(seconds=5)
    return Payment(
        id=uuid4(),
        amount=Decimal("1500.50"),
        currency=Currency.RUB,
        description="Webhook order",
        metadata={"order": "webhook"},
        status=PaymentStatus.SUCCEEDED,
        api_key_hash="e" * 64,
        idempotency_key=f"webhook-{uuid4()}",
        request_hash="f" * 64,
        webhook_url="https://merchant.example/hooks",
        created_at=now,
        processed_at=now + timedelta(seconds=1),
    )


def _delivery(payment: Payment, *, url: str | None = None) -> WebhookDelivery:
    event_id = uuid4()
    processed_at = payment.processed_at
    assert processed_at is not None
    return WebhookDelivery(
        id=uuid4(),
        payment_id=payment.id,
        event_id=event_id,
        webhook_url=url or payment.webhook_url or "https://merchant.example/hooks",
        payload={
            "event_id": str(event_id),
            "event_type": "payment.succeeded",
            "payment_id": str(payment.id),
            "status": "succeeded",
            "amount": format(payment.amount, "f"),
            "currency": payment.currency.value,
            "processed_at": processed_at.isoformat(),
        },
        status=WebhookDeliveryStatus.PENDING,
        attempts=0,
        next_attempt_at=processed_at,
        locked_until=None,
        last_error=None,
        created_at=processed_at,
        delivered_at=None,
    )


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


async def _drain(session_factory) -> None:
    horizon = datetime(9999, 1, 1, tzinfo=UTC)
    async with SqlAlchemyUnitOfWork(session_factory) as unit_of_work:
        assert unit_of_work.webhook_deliveries is not None
        while True:
            claimed = await unit_of_work.webhook_deliveries.claim_due(
                now=horizon,
                lease=timedelta(seconds=30),
                limit=100,
            )
            if not claimed:
                break
            for row in claimed:
                assert row.locked_until is not None
                await unit_of_work.webhook_deliveries.mark_failed(
                    row.id,
                    locked_until=row.locked_until,
                    last_error="test_cleanup",
                )
        await unit_of_work.commit()


@pytest.fixture
async def session_factory(integration_settings: Settings):
    engine = create_database_engine(integration_settings)
    factory = create_session_factory(engine)
    try:
        yield factory
    finally:
        await engine.dispose()


def _dispatcher(session_factory, client: object, clock: Clock) -> WebhookDispatcher:
    return WebhookDispatcher(
        lambda: SqlAlchemyUnitOfWork(session_factory),
        client,  # type: ignore[arg-type]
        clock,
        batch_size=10,
        lease=timedelta(seconds=30),
        max_attempts=3,
        backoff_base=timedelta(seconds=1),
        backoff_cap=timedelta(seconds=300),
    )


async def _save(session_factory, payment: Payment, delivery: WebhookDelivery) -> None:
    async with SqlAlchemyUnitOfWork(session_factory) as unit_of_work:
        assert unit_of_work.payments is not None
        assert unit_of_work.webhook_deliveries is not None
        await unit_of_work.payments.add(payment)
        await unit_of_work.webhook_deliveries.add(delivery)
        await unit_of_work.commit()


async def _load(session_factory, delivery_id):
    async with SqlAlchemyUnitOfWork(session_factory) as unit_of_work:
        assert unit_of_work.webhook_deliveries is not None
        return await unit_of_work.webhook_deliveries.get(delivery_id)


@pytest.fixture(autouse=True)
async def _quiet(session_factory) -> None:
    await _drain(session_factory)


async def test_success_and_permanent_failure_and_three_server_errors(session_factory) -> None:
    clock = Clock()
    ok_payment = _payment()
    denied = _payment()
    flaky = _payment()
    ok = _delivery(ok_payment)
    gone = _delivery(denied)
    retry = _delivery(flaky)
    await _save(session_factory, ok_payment, ok)
    await _save(session_factory, denied, gone)
    await _save(session_factory, flaky, retry)
    client = RecordingClient(
        {
            str(ok.event_id): [200],
            str(gone.event_id): [404],
            str(retry.event_id): [500, 500, 500],
        }
    )
    dispatcher = _dispatcher(session_factory, client, clock)
    claimed = await dispatcher.deliver_batch()
    assert claimed == 3
    stored_ok = await _load(session_factory, ok.id)
    stored_gone = await _load(session_factory, gone.id)
    stored_retry = await _load(session_factory, retry.id)
    assert stored_ok is not None and stored_ok.status is WebhookDeliveryStatus.SUCCEEDED
    assert stored_gone is not None and stored_gone.status is WebhookDeliveryStatus.FAILED
    assert stored_gone.last_error == "http_404"
    assert stored_gone.attempts == 1
    assert stored_retry is not None and stored_retry.status is WebhookDeliveryStatus.PENDING
    assert stored_retry.attempts == 1
    assert set(client.event_ids) == {str(ok.event_id), str(gone.event_id), str(retry.event_id)}

    clock.advance(timedelta(seconds=1))
    await dispatcher.deliver_batch()
    clock.advance(timedelta(seconds=2))
    await dispatcher.deliver_batch()
    finished = await _load(session_factory, retry.id)
    assert finished is not None
    assert finished.status is WebhookDeliveryStatus.FAILED
    assert finished.attempts == 3
    assert client.event_ids.count(str(retry.event_id)) == 3


async def test_expired_lease_is_sent_once_after_a_crash_before_http(session_factory) -> None:
    clock = Clock()
    payment = _payment()
    delivery = _delivery(payment)
    await _save(session_factory, payment, delivery)
    async with SqlAlchemyUnitOfWork(session_factory) as unit_of_work:
        assert unit_of_work.webhook_deliveries is not None
        claimed = await unit_of_work.webhook_deliveries.claim_due(
            now=clock.now(),
            lease=timedelta(seconds=30),
            limit=10,
        )
        await unit_of_work.commit()
    assert claimed[0].id == delivery.id
    assert claimed[0].attempts == 0
    clock.advance(timedelta(seconds=31))
    client = RecordingClient([200])
    await _dispatcher(session_factory, client, clock).deliver_batch()
    stored = await _load(session_factory, delivery.id)
    assert client.event_ids == [str(delivery.event_id)]
    assert stored is not None and stored.status is WebhookDeliveryStatus.SUCCEEDED
    assert stored.attempts == 1


async def test_crash_after_http_and_before_mark_posts_the_same_event_again(session_factory) -> None:
    clock = Clock()
    payment = _payment()
    delivery = _delivery(payment)
    await _save(session_factory, payment, delivery)
    client = RecordingClient([200, 200])
    gate = {"commits": 0}

    class Crash:
        def __init__(self) -> None:
            self._inner = SqlAlchemyUnitOfWork(session_factory)

        async def __aenter__(self) -> "Crash":
            await self._inner.__aenter__()
            return self

        async def __aexit__(self, exc_type: object, exc: object, traceback: object) -> None:
            await self._inner.__aexit__(exc_type, exc, traceback)  # type: ignore[arg-type]

        async def commit(self) -> None:
            gate["commits"] += 1
            if gate["commits"] == 2:
                raise RuntimeError("crash before mark")
            await self._inner.commit()

        def __getattr__(self, name: str) -> object:
            return getattr(self._inner, name)

    dispatcher = WebhookDispatcher(
        Crash,
        client,
        clock,
        batch_size=10,
        lease=timedelta(seconds=30),
        max_attempts=3,
        backoff_base=timedelta(seconds=1),
        backoff_cap=timedelta(seconds=300),
    )
    await dispatcher.deliver_batch()
    parked = await _load(session_factory, delivery.id)
    assert parked is not None and parked.status is WebhookDeliveryStatus.PROCESSING
    assert parked.attempts == 0
    clock.advance(timedelta(seconds=31))
    recovered = WebhookDispatcher(
        lambda: SqlAlchemyUnitOfWork(session_factory),
        client,
        clock,
        batch_size=10,
        lease=timedelta(seconds=30),
        max_attempts=3,
        backoff_base=timedelta(seconds=1),
        backoff_cap=timedelta(seconds=300),
    )
    await recovered.deliver_batch()
    stored = await _load(session_factory, delivery.id)
    assert client.event_ids == [str(delivery.event_id), str(delivery.event_id)]
    assert stored is not None and stored.status is WebhookDeliveryStatus.SUCCEEDED


async def test_two_workers_do_not_deliver_the_same_row(session_factory) -> None:
    clock = Clock()
    deliveries = []
    for _ in range(4):
        payment = _payment()
        delivery = _delivery(payment)
        await _save(session_factory, payment, delivery)
        deliveries.append(delivery)
    client = RecordingClient([200, 200, 200, 200])
    first = _dispatcher(session_factory, client, clock)
    second = _dispatcher(session_factory, client, clock)
    await asyncio.gather(first.deliver_batch(), second.deliver_batch())
    assert sorted(client.event_ids) == sorted(str(item.event_id) for item in deliveries)
    for delivery in deliveries:
        stored = await _load(session_factory, delivery.id)
        assert stored is not None and stored.status is WebhookDeliveryStatus.SUCCEEDED


async def test_localhost_is_failed_without_a_retry(session_factory) -> None:
    clock = Clock()
    payment = _payment()
    delivery = _delivery(payment, url="http://127.0.0.1/hook")
    await _save(session_factory, payment, delivery)
    http = httpx.AsyncClient(
        timeout=httpx.Timeout(1.0),
        follow_redirects=False,
        trust_env=False,
        transport=httpx.AsyncHTTPTransport(retries=0),
    )
    client = WebhookHttpClient(http, SystemResolver(), clock, secret="test-secret")
    try:
        await _dispatcher(session_factory, client, clock).deliver_batch()
    finally:
        await client.aclose()
    stored = await _load(session_factory, delivery.id)
    clock.advance(timedelta(hours=1))
    again = RecordingClient([200])
    await _dispatcher(session_factory, again, clock).deliver_batch()
    reloaded = await _load(session_factory, delivery.id)
    assert stored is not None and stored.status is WebhookDeliveryStatus.FAILED
    assert stored.last_error == "unsafe_webhook_url"
    assert again.event_ids == []
    assert reloaded is not None and reloaded.status is WebhookDeliveryStatus.FAILED
