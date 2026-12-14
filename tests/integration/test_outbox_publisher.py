import asyncio
import os
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from pydantic import SecretStr

from app.application.services.publish_outbox import OutboxPublisher
from app.core.config import Settings
from app.domain.entities.outbox import OutboxMessage
from app.domain.enums.statuses import OutboxStatus
from app.domain.events.payment import PAYMENT_PROCESSING_REQUESTED, WEBHOOK_DELIVERY_REQUESTED
from app.infrastructure.database.session import create_database_engine, create_session_factory
from app.infrastructure.database.unit_of_work import SqlAlchemyUnitOfWork
from app.infrastructure.messaging.rabbitmq.publishers.payment import RabbitPaymentPublisher

pytestmark = pytest.mark.integration

_LEASE = timedelta(seconds=30)
_BASE = timedelta(seconds=5)
_CAP = timedelta(minutes=5)


class Clock:
    def __init__(self, current: datetime) -> None:
        self.current = current

    def now(self) -> datetime:
        return self.current


class RecordingBroker:
    def __init__(self, error: BaseException | None = None) -> None:
        self.error = error
        self.ids: list[UUID] = []
        self.persist: list[bool] = []
        self.routing_keys: list[str] = []

    async def publish(
        self,
        message: object = None,
        queue: str = "",
        exchange: object = None,
        **kwargs: object,
    ) -> object:
        if self.error is not None:
            raise self.error
        body = message if isinstance(message, dict) else {}
        self.ids.append(UUID(str(body["event_id"])))
        self.persist.append(kwargs.get("persist") is True)
        self.routing_keys.append(str(kwargs.get("routing_key")))
        return "confirmed"


@pytest.fixture
def database_url() -> str:
    if os.environ.get("RUN_INTEGRATION") != "1":
        pytest.skip("set RUN_INTEGRATION=1 to run database tests")
    url = os.environ.get("DATABASE_URL")
    if not url:
        pytest.skip("DATABASE_URL is required")
    return url


@pytest.fixture
async def session_factory(database_url: str):
    settings = Settings(
        environment="test",
        log_level="ERROR",
        database_url=database_url,
        api_key_pepper=SecretStr("test-pepper"),
        db_connect_timeout_seconds=3,
        _env_file=None,
    )
    engine = create_database_engine(settings)
    factory = create_session_factory(engine)
    try:
        yield factory
    finally:
        await engine.dispose()


def _row(now: datetime, **overrides: object) -> OutboxMessage:
    payment_id = uuid4()
    values: dict[str, object] = {
        "id": uuid4(),
        "aggregate_id": payment_id,
        "event_type": PAYMENT_PROCESSING_REQUESTED,
        "payload": {
            "payment_id": str(payment_id),
            "amount": "10.00",
            "currency": "RUB",
            "occurred_at": now.isoformat(),
        },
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


def _service(
    session_factory: object,
    publisher: object,
    clock: Clock,
    *,
    worker_id: str,
    batch_size: int = 10,
) -> OutboxPublisher:
    return OutboxPublisher(
        lambda: SqlAlchemyUnitOfWork(session_factory),  # type: ignore[arg-type]
        publisher,  # type: ignore[arg-type]
        clock,
        worker_id=worker_id,
        batch_size=batch_size,
        lease=_LEASE,
        backoff_base=_BASE,
        backoff_cap=_CAP,
        event_types=(PAYMENT_PROCESSING_REQUESTED,),
    )


async def _insert(session_factory: object, *rows: OutboxMessage) -> None:
    async with SqlAlchemyUnitOfWork(session_factory) as unit_of_work:  # type: ignore[arg-type]
        assert unit_of_work.outbox is not None
        for row in rows:
            await unit_of_work.outbox.add(row)
        await unit_of_work.commit()


async def _load(session_factory: object, message_id: UUID) -> OutboxMessage:
    async with SqlAlchemyUnitOfWork(session_factory) as unit_of_work:  # type: ignore[arg-type]
        assert unit_of_work.outbox is not None
        loaded = await unit_of_work.outbox.get(message_id)
    assert loaded is not None
    return loaded


_FAR_FUTURE = datetime(9999, 1, 1, tzinfo=UTC)


async def _quiesce(session_factory: object) -> None:
    async with SqlAlchemyUnitOfWork(session_factory) as unit_of_work:  # type: ignore[arg-type]
        assert unit_of_work.outbox is not None
        while True:
            claimed = await unit_of_work.outbox.claim_due(
                worker_id="cleanup",
                now=_FAR_FUTURE,
                lease=timedelta(seconds=30),
                limit=100,
            )
            if not claimed:
                break
            for message in claimed:
                published = await unit_of_work.outbox.mark_published(
                    message.id,
                    worker_id="cleanup",
                    published_at=_FAR_FUTURE,
                )
                assert published
        await unit_of_work.commit()


async def test_confirmed_publish_marks_the_row_after_the_claim_commits(session_factory) -> None:
    now = datetime.now(UTC)
    await _quiesce(session_factory)
    row = _row(now)
    await _insert(session_factory, row)
    seen: list[OutboxStatus] = []

    class ObservingBroker(RecordingBroker):
        async def publish(
            self,
            message: object = None,
            queue: str = "",
            exchange: object = None,
            **kwargs: object,
        ) -> object:
            async with SqlAlchemyUnitOfWork(session_factory) as other:
                assert other.outbox is not None
                current = await other.outbox.get(row.id)
            assert current is not None
            seen.append(current.status)
            return await super().publish(message, queue, exchange, **kwargs)

    broker = ObservingBroker()
    publisher = RabbitPaymentPublisher(broker, timeout_seconds=5)
    claimed = await _service(
        session_factory, publisher, Clock(now), worker_id="relay-a"
    ).publish_batch()
    stored = await _load(session_factory, row.id)
    assert claimed == 1
    assert seen == [OutboxStatus.PROCESSING]
    assert stored.status is OutboxStatus.PUBLISHED
    assert broker.persist == [True]
    assert broker.routing_keys == ["payment.created"]
    assert broker.ids == [row.id]


async def test_unavailable_broker_keeps_the_row_and_a_later_attempt_publishes_it(
    session_factory,
) -> None:
    now = datetime.now(UTC)
    await _quiesce(session_factory)
    row = _row(now)
    await _insert(session_factory, row)
    clock = Clock(now)
    broker = RecordingBroker(error=ConnectionError("amqp://payments:secret@rabbit:5672/"))
    publisher = RabbitPaymentPublisher(broker, timeout_seconds=5)
    service = _service(session_factory, publisher, clock, worker_id="relay-down")
    await service.publish_batch()
    waiting = await _load(session_factory, row.id)
    assert waiting.status is OutboxStatus.PENDING
    assert waiting.attempts == 1
    assert waiting.locked_by is None
    assert waiting.last_error == "PublishNotConfirmed"
    assert "secret" not in (waiting.last_error or "")
    assert waiting.next_attempt_at == now + _BASE

    clock.current = waiting.next_attempt_at
    broker.error = None
    await service.publish_batch()
    stored = await _load(session_factory, row.id)
    assert stored.status is OutboxStatus.PUBLISHED
    assert broker.ids == [row.id]


async def test_crash_before_send_is_recovered_when_the_lease_expires(session_factory) -> None:
    now = datetime.now(UTC)
    await _quiesce(session_factory)
    row = _row(now)
    await _insert(session_factory, row)
    async with SqlAlchemyUnitOfWork(session_factory) as unit_of_work:
        assert unit_of_work.outbox is not None
        claimed = await unit_of_work.outbox.claim_due(
            worker_id="dead-before-send",
            now=now,
            lease=_LEASE,
            limit=10,
        )
        await unit_of_work.commit()
    assert [item.id for item in claimed] == [row.id]

    broker = RecordingBroker()
    await _service(
        session_factory,
        RabbitPaymentPublisher(broker, timeout_seconds=5),
        Clock(now + _LEASE + timedelta(seconds=1)),
        worker_id="relay-restarted",
    ).publish_batch()
    stored = await _load(session_factory, row.id)
    assert stored.status is OutboxStatus.PUBLISHED
    assert broker.ids == [row.id]


async def test_crash_after_confirm_publishes_the_same_event_again(session_factory) -> None:
    now = datetime.now(UTC)
    await _quiesce(session_factory)
    row = _row(now)
    await _insert(session_factory, row)
    async with SqlAlchemyUnitOfWork(session_factory) as unit_of_work:
        assert unit_of_work.outbox is not None
        await unit_of_work.outbox.claim_due(
            worker_id="dead-after-confirm",
            now=now,
            lease=_LEASE,
            limit=10,
        )
        await unit_of_work.commit()
    already_sent = [row.id]

    broker = RecordingBroker()
    await _service(
        session_factory,
        RabbitPaymentPublisher(broker, timeout_seconds=5),
        Clock(now + _LEASE + timedelta(seconds=1)),
        worker_id="relay-restarted",
    ).publish_batch()
    stored = await _load(session_factory, row.id)
    assert stored.status is OutboxStatus.PUBLISHED
    assert already_sent + broker.ids == [row.id, row.id]


async def test_expired_lease_can_be_published_by_another_worker(session_factory) -> None:
    now = datetime.now(UTC)
    await _quiesce(session_factory)
    row = _row(now)
    await _insert(session_factory, row)
    clock = Clock(now)
    first_broker = RecordingBroker()
    second_broker = RecordingBroker()
    first = _service(
        session_factory,
        RabbitPaymentPublisher(first_broker, timeout_seconds=5),
        clock,
        worker_id="relay-a",
    )
    second = _service(
        session_factory,
        RabbitPaymentPublisher(second_broker, timeout_seconds=5),
        clock,
        worker_id="relay-b",
    )

    original = first._publisher.publish

    async def steal_during_publish(
        *, message_id: UUID, routing_key: str, payload: dict[str, object]
    ) -> None:
        clock.current = now + _LEASE + timedelta(seconds=1)
        await second.publish_batch()
        await original(message_id=message_id, routing_key=routing_key, payload=payload)

    first._publisher.publish = steal_during_publish  # type: ignore[method-assign]
    await first.publish_batch()
    stored = await _load(session_factory, row.id)
    assert stored.status is OutboxStatus.PUBLISHED
    assert stored.locked_by is None
    assert first_broker.ids == [row.id]
    assert second_broker.ids == [row.id]


async def test_two_publishers_split_a_batch_without_dropping_rows(session_factory) -> None:
    now = datetime.now(UTC)
    await _quiesce(session_factory)
    rows = [_row(now) for _ in range(6)]
    webhook = _row(now, event_type=WEBHOOK_DELIVERY_REQUESTED, aggregate_id=uuid4())
    await _insert(session_factory, *rows, webhook)
    first_broker = RecordingBroker()
    second_broker = RecordingBroker()
    clock = Clock(now)
    first = _service(
        session_factory,
        RabbitPaymentPublisher(first_broker, timeout_seconds=5),
        clock,
        worker_id="relay-a",
        batch_size=10,
    )
    second = _service(
        session_factory,
        RabbitPaymentPublisher(second_broker, timeout_seconds=5),
        clock,
        worker_id="relay-b",
        batch_size=10,
    )
    await asyncio.gather(first.publish_batch(), second.publish_batch())
    published = set(first_broker.ids) | set(second_broker.ids)
    assert published == {row.id for row in rows}
    assert len(first_broker.ids) + len(second_broker.ids) == len(rows)
    for row in rows:
        stored = await _load(session_factory, row.id)
        assert stored.status is OutboxStatus.PUBLISHED
    webhook_row = await _load(session_factory, webhook.id)
    assert webhook_row.status is OutboxStatus.PENDING


async def test_batch_size_leaves_the_remainder_for_the_next_poll(session_factory) -> None:
    now = datetime.now(UTC)
    await _quiesce(session_factory)
    rows = [_row(now) for _ in range(3)]
    await _insert(session_factory, *rows)
    broker = RecordingBroker()
    service = _service(
        session_factory,
        RabbitPaymentPublisher(broker, timeout_seconds=5),
        Clock(now),
        worker_id="relay-batch",
        batch_size=2,
    )
    first = await service.publish_batch()
    second = await service.publish_batch()
    assert first == 2
    assert second == 1
    assert len(broker.ids) == 3
    for row in rows:
        stored = await _load(session_factory, row.id)
        assert stored.status is OutboxStatus.PUBLISHED
