import hashlib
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
from sqlalchemy.exc import IntegrityError

from app.core.config import Settings
from app.domain.entities.outbox import OutboxMessage
from app.domain.entities.payment import Payment
from app.domain.entities.webhook_delivery import WebhookDelivery
from app.domain.enums.statuses import Currency, OutboxStatus, PaymentStatus, WebhookDeliveryStatus
from app.domain.exceptions.payment import IdempotencyConflict
from app.infrastructure.database.session import create_database_engine, create_session_factory
from app.infrastructure.database.unit_of_work import SqlAlchemyUnitOfWork

pytestmark = pytest.mark.integration

_FAR_FUTURE = datetime(9999, 1, 1, tzinfo=UTC)


def _digest(seed: str) -> str:
    return hashlib.sha256(seed.encode()).hexdigest()


def _payment(**overrides: object) -> Payment:
    now = datetime.now(UTC)
    values: dict[str, object] = {
        "id": uuid4(),
        "amount": Decimal("10.50"),
        "currency": Currency.RUB,
        "description": "Order",
        "metadata": {"order": "1"},
        "status": PaymentStatus.PENDING,
        "api_key_hash": _digest("client-a"),
        "idempotency_key": f"key-{uuid4()}",
        "request_hash": _digest("body"),
        "webhook_url": None,
        "created_at": now,
        "processed_at": None,
    }
    values.update(overrides)
    return Payment(**values)  # type: ignore[arg-type]


def _outbox(**overrides: object) -> OutboxMessage:
    now = datetime.now(UTC)
    values: dict[str, object] = {
        "id": uuid4(),
        "aggregate_id": uuid4(),
        "event_type": "payment.processing_requested",
        "payload": {"payment_id": "1"},
        "status": OutboxStatus.PENDING,
        "attempts": 0,
        "next_attempt_at": now,
        "locked_until": None,
        "locked_by": None,
        "last_error": None,
        "created_at": now,
        "published_at": None,
    }
    values.update(overrides)
    return OutboxMessage(**values)  # type: ignore[arg-type]


def _delivery(payment_id, **overrides: object) -> WebhookDelivery:
    now = datetime.now(UTC)
    values: dict[str, object] = {
        "id": uuid4(),
        "payment_id": payment_id,
        "event_id": uuid4(),
        "webhook_url": "https://merchant.example/hooks",
        "payload": {"status": "succeeded"},
        "status": WebhookDeliveryStatus.PENDING,
        "attempts": 0,
        "next_attempt_at": now,
        "locked_until": None,
        "last_error": None,
        "created_at": now,
        "delivered_at": None,
    }
    values.update(overrides)
    return WebhookDelivery(**values)  # type: ignore[arg-type]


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


async def _quiesce_workers(session_factory) -> None:
    async with SqlAlchemyUnitOfWork(session_factory) as unit_of_work:
        assert unit_of_work.outbox is not None
        assert unit_of_work.webhook_deliveries is not None
        while True:
            messages = await unit_of_work.outbox.claim_due(
                worker_id="cleanup",
                now=_FAR_FUTURE,
                lease=timedelta(seconds=30),
                limit=100,
            )
            if not messages:
                break
            for message in messages:
                published = await unit_of_work.outbox.mark_published(
                    message.id,
                    worker_id="cleanup",
                    published_at=_FAR_FUTURE,
                )
                assert published
        while True:
            deliveries = await unit_of_work.webhook_deliveries.claim_due(
                now=_FAR_FUTURE,
                lease=timedelta(seconds=30),
                limit=100,
            )
            if not deliveries:
                break
            for delivery in deliveries:
                assert delivery.locked_until is not None
                delivered = await unit_of_work.webhook_deliveries.mark_delivered(
                    delivery.id,
                    locked_until=delivery.locked_until,
                    delivered_at=_FAR_FUTURE,
                )
                assert delivered
        await unit_of_work.commit()


async def test_idempotency_key_is_unique_inside_one_api_key(session_factory) -> None:
    shared_key = f"key-{uuid4()}"
    first = _payment(api_key_hash=_digest("client-a"), idempotency_key=shared_key)
    other_client = _payment(api_key_hash=_digest("client-b"), idempotency_key=shared_key)
    duplicate = _payment(api_key_hash=_digest("client-a"), idempotency_key=shared_key)

    async with SqlAlchemyUnitOfWork(session_factory) as unit_of_work:
        assert unit_of_work.payments is not None
        await unit_of_work.payments.add(first)
        await unit_of_work.payments.add(other_client)
        await unit_of_work.commit()

    with pytest.raises(IdempotencyConflict):
        async with SqlAlchemyUnitOfWork(session_factory) as unit_of_work:
            assert unit_of_work.payments is not None
            await unit_of_work.payments.add(duplicate)


async def test_claim_skips_rows_locked_by_another_transaction(session_factory) -> None:
    await _quiesce_workers(session_factory)
    now = datetime.now(UTC)
    rows = [_outbox(next_attempt_at=now, created_at=now) for _ in range(3)]
    async with SqlAlchemyUnitOfWork(session_factory) as unit_of_work:
        assert unit_of_work.outbox is not None
        for row in rows:
            await unit_of_work.outbox.add(row)
        await unit_of_work.commit()

    async with SqlAlchemyUnitOfWork(session_factory) as first:
        assert first.outbox is not None
        claimed = await first.outbox.claim_due(
            worker_id="relay-a",
            now=now,
            lease=timedelta(seconds=30),
            limit=2,
        )
        assert len(claimed) == 2
        assert {message.attempts for message in claimed} == {0}
        await first.session.execute(text("SET LOCAL lock_timeout = '2s'"))
        async with SqlAlchemyUnitOfWork(session_factory) as second:
            assert second.outbox is not None
            await second.session.execute(text("SET LOCAL lock_timeout = '2s'"))
            remaining = await second.outbox.claim_due(
                worker_id="relay-b",
                now=now,
                lease=timedelta(seconds=30),
                limit=10,
            )
        assert len(remaining) == 1
        assert remaining[0].id not in {message.id for message in claimed}


async def test_expired_lease_can_be_taken_and_the_old_worker_cannot_finish(session_factory) -> None:
    await _quiesce_workers(session_factory)
    now = datetime.now(UTC)
    message = _outbox(
        status=OutboxStatus.PROCESSING,
        locked_by="worker-a",
        locked_until=now - timedelta(seconds=5),
        next_attempt_at=now - timedelta(seconds=5),
    )
    async with SqlAlchemyUnitOfWork(session_factory) as unit_of_work:
        assert unit_of_work.outbox is not None
        await unit_of_work.outbox.add(message)
        await unit_of_work.commit()

    async with SqlAlchemyUnitOfWork(session_factory) as unit_of_work:
        assert unit_of_work.outbox is not None
        claimed = await unit_of_work.outbox.claim_due(
            worker_id="worker-b",
            now=now,
            lease=timedelta(seconds=30),
            limit=10,
        )
        await unit_of_work.commit()
    assert [item.id for item in claimed] == [message.id]
    assert claimed[0].locked_by == "worker-b"
    assert claimed[0].attempts == 0

    async with SqlAlchemyUnitOfWork(session_factory) as unit_of_work:
        assert unit_of_work.outbox is not None
        stale = await unit_of_work.outbox.mark_published(
            message.id,
            worker_id="worker-a",
            published_at=now,
        )
        current = await unit_of_work.outbox.mark_published(
            message.id,
            worker_id="worker-b",
            published_at=now,
        )
        await unit_of_work.commit()
    assert stale is False
    assert current is True


async def test_terminal_payment_update_happens_once(session_factory) -> None:
    payment = _payment()
    processed_at = payment.created_at + timedelta(seconds=1)
    async with SqlAlchemyUnitOfWork(session_factory) as unit_of_work:
        assert unit_of_work.payments is not None
        await unit_of_work.payments.add(payment)
        first = await unit_of_work.payments.mark_terminal(
            payment.id,
            status=PaymentStatus.SUCCEEDED,
            processed_at=processed_at,
        )
        second = await unit_of_work.payments.mark_terminal(
            payment.id,
            status=PaymentStatus.FAILED,
            processed_at=processed_at,
        )
        stored = await unit_of_work.payments.get(payment.id)
        await unit_of_work.commit()
    assert first is True
    assert second is False
    assert stored is not None
    assert stored.status is PaymentStatus.SUCCEEDED
    assert stored.processed_at == processed_at


async def test_database_rejects_unknown_currency_and_missing_payment(session_factory) -> None:
    async with SqlAlchemyUnitOfWork(session_factory) as unit_of_work:
        with pytest.raises(IntegrityError):
            await unit_of_work.session.execute(
                text(
                    """
                    INSERT INTO payments (
                        id, amount, currency, metadata, status, api_key_hash,
                        idempotency_key, request_hash, created_at
                    ) VALUES (
                        :id, 10.00, 'GBP', '{}'::jsonb, 'pending', :api_key_hash,
                        :idempotency_key, :request_hash, now()
                    )
                    """
                ),
                {
                    "id": uuid4(),
                    "api_key_hash": _digest("client-a"),
                    "idempotency_key": f"key-{uuid4()}",
                    "request_hash": _digest("body"),
                },
            )

    with pytest.raises(IntegrityError):
        async with SqlAlchemyUnitOfWork(session_factory) as unit_of_work:
            assert unit_of_work.webhook_deliveries is not None
            await unit_of_work.webhook_deliveries.add(_delivery(uuid4()))


async def test_webhook_completion_matches_the_lease_timestamp(session_factory) -> None:
    await _quiesce_workers(session_factory)
    payment = _payment(webhook_url="https://merchant.example/hooks")
    delivery = _delivery(payment.id)
    now = datetime.now(UTC)
    async with SqlAlchemyUnitOfWork(session_factory) as unit_of_work:
        assert unit_of_work.payments is not None
        assert unit_of_work.webhook_deliveries is not None
        await unit_of_work.payments.add(payment)
        await unit_of_work.webhook_deliveries.add(delivery)
        await unit_of_work.commit()

    async with SqlAlchemyUnitOfWork(session_factory) as unit_of_work:
        assert unit_of_work.webhook_deliveries is not None
        claimed = await unit_of_work.webhook_deliveries.claim_due(
            now=now,
            lease=timedelta(seconds=30),
            limit=10,
        )
        match = next(item for item in claimed if item.id == delivery.id)
        assert match.attempts == 0
        assert match.locked_until is not None
        wrong = await unit_of_work.webhook_deliveries.mark_delivered(
            delivery.id,
            locked_until=now,
            delivered_at=now,
        )
        right = await unit_of_work.webhook_deliveries.mark_delivered(
            delivery.id,
            locked_until=match.locked_until,
            delivered_at=now,
        )
        stored = await unit_of_work.webhook_deliveries.get(delivery.id)
        await unit_of_work.commit()
    assert wrong is False
    assert right is True
    assert stored is not None
    assert stored.status is WebhookDeliveryStatus.SUCCEEDED
    assert stored.attempts == 1
