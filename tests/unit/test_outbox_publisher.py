import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from sqlalchemy.dialects import postgresql

from app.application.services.publish_outbox import (
    OutboxPublisher,
    OutboxRelay,
    backoff_delay,
)
from app.core.logging import configure_logging
from app.domain.entities.outbox import OutboxMessage
from app.domain.enums.statuses import OutboxStatus
from app.domain.events.payment import PAYMENT_PROCESSING_REQUESTED, WEBHOOK_DELIVERY_REQUESTED
from app.infrastructure.database.repositories.outbox import (
    outbox_claim_statement,
    outbox_mark_published_statement,
    outbox_reschedule_statement,
)
from tests.conftest import make_settings

_NOW = datetime(2026, 12, 14, 12, 0, tzinfo=UTC)
_LEASE = timedelta(seconds=30)
_BASE = timedelta(seconds=1)
_CAP = timedelta(seconds=300)


class Clock:
    def __init__(self, current: datetime = _NOW) -> None:
        self.current = current

    def now(self) -> datetime:
        return self.current


class Store:
    def __init__(self) -> None:
        self.rows: dict[UUID, OutboxMessage] = {}
        self.open_depth = 0
        self.lose_lease = False
        self.fail_mark = False


class MemoryWork:
    def __init__(self, store: Store) -> None:
        self.outbox = _Outbox(store, self)
        self.payments = None
        self.webhook_deliveries = None
        self._store = store
        self._staged: list[object] = []

    async def __aenter__(self) -> "MemoryWork":
        self._store.open_depth += 1
        return self

    async def __aexit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self._store.open_depth -= 1

    async def commit(self) -> None:
        for apply in self._staged:
            apply()  # type: ignore[operator]
        self._staged.clear()

    async def rollback(self) -> None:
        self._staged.clear()

    def stage(self, apply: object) -> None:
        self._staged.append(apply)


class _Outbox:
    def __init__(self, store: Store, work: MemoryWork) -> None:
        self._store = store
        self._work = work

    async def claim_due(
        self,
        *,
        worker_id: str,
        now: datetime,
        lease: timedelta,
        limit: int = 50,
        event_types: tuple[str, ...] | None = None,
    ) -> list[OutboxMessage]:
        due = [
            row
            for row in self._store.rows.values()
            if _is_due(row, now=now, event_types=event_types)
        ]
        due.sort(key=lambda row: (row.next_attempt_at, row.created_at, row.id))
        leased = [
            replace(
                row,
                status=OutboxStatus.PROCESSING,
                locked_by=worker_id,
                locked_until=now + lease,
            )
            for row in due[:limit]
        ]

        def apply() -> None:
            for row in leased:
                self._store.rows[row.id] = row

        self._work.stage(apply)
        return leased

    async def mark_published(
        self, message_id: UUID, *, worker_id: str, published_at: datetime
    ) -> bool:
        if self._store.fail_mark:
            raise RuntimeError("postgresql://user:secret@db/payments")
        current = self._store.rows[message_id]
        owned = (
            not self._store.lose_lease
            and current.status is OutboxStatus.PROCESSING
            and current.locked_by == worker_id
        )
        if not owned:
            return False
        updated = replace(
            current,
            status=OutboxStatus.PUBLISHED,
            published_at=published_at,
            locked_by=None,
            locked_until=None,
        )

        def apply() -> None:
            self._store.rows[message_id] = updated

        self._work.stage(apply)
        return True

    async def reschedule(
        self,
        message_id: UUID,
        *,
        worker_id: str,
        next_attempt_at: datetime,
        last_error: str,
    ) -> bool:
        current = self._store.rows[message_id]
        if current.status is not OutboxStatus.PROCESSING or current.locked_by != worker_id:
            return False
        updated = replace(
            current,
            status=OutboxStatus.PENDING,
            attempts=min(current.attempts + 1, 100),
            next_attempt_at=next_attempt_at,
            last_error=last_error,
            locked_by=None,
            locked_until=None,
        )

        def apply() -> None:
            self._store.rows[message_id] = updated

        self._work.stage(apply)
        return True


class RecordingPublisher:
    def __init__(self, store: Store, error: BaseException | None = None) -> None:
        self.store = store
        self.error = error
        self.depths: list[int] = []
        self.ids: list[UUID] = []

    async def publish(
        self, *, message_id: UUID, routing_key: str, payload: dict[str, object]
    ) -> None:
        self.depths.append(self.store.open_depth)
        self.ids.append(message_id)
        if self.error is not None:
            raise self.error


def _message(**overrides: object) -> OutboxMessage:
    values: dict[str, object] = {
        "id": uuid4(),
        "aggregate_id": uuid4(),
        "event_type": PAYMENT_PROCESSING_REQUESTED,
        "payload": {"payment_id": str(uuid4())},
        "status": OutboxStatus.PENDING,
        "attempts": 0,
        "next_attempt_at": _NOW,
        "locked_until": None,
        "locked_by": None,
        "last_error": None,
        "created_at": _NOW,
        "published_at": None,
    }
    values.update(overrides)
    return OutboxMessage(**values)  # type: ignore[arg-type]


def _publisher(
    store: Store,
    broker: RecordingPublisher,
    clock: Clock,
    *,
    batch_size: int = 10,
    worker_id: str = "relay-a",
) -> OutboxPublisher:
    return OutboxPublisher(
        lambda: MemoryWork(store),
        broker,
        clock,
        worker_id=worker_id,
        batch_size=batch_size,
        lease=_LEASE,
        backoff_base=_BASE,
        backoff_cap=_CAP,
        event_types=(PAYMENT_PROCESSING_REQUESTED,),
    )


def _is_due(row: OutboxMessage, *, now: datetime, event_types: tuple[str, ...] | None) -> bool:
    if event_types is not None and row.event_type not in event_types:
        return False
    if row.status is OutboxStatus.PENDING:
        return row.next_attempt_at <= now
    if row.status is OutboxStatus.PROCESSING and row.locked_until is not None:
        return row.locked_until < now
    return False


def test_backoff_doubles_until_the_cap() -> None:
    assert backoff_delay(0, base=_BASE, cap=_CAP) == timedelta(seconds=1)
    assert backoff_delay(1, base=_BASE, cap=_CAP) == timedelta(seconds=2)
    assert backoff_delay(3, base=_BASE, cap=_CAP) == timedelta(seconds=8)
    assert backoff_delay(20, base=_BASE, cap=_CAP) == _CAP


def test_outbox_statements_lock_and_keep_ownership() -> None:
    claim = str(
        outbox_claim_statement(
            now=_NOW,
            limit=50,
            event_types=(PAYMENT_PROCESSING_REQUESTED,),
        ).compile(dialect=postgresql.dialect())
    )
    assert "FOR UPDATE SKIP LOCKED" in claim
    assert "next_attempt_at" in claim
    assert "locked_until" in claim
    assert "event_type" in claim
    published_sql = outbox_mark_published_statement(
        uuid4(), worker_id="relay-a", published_at=_NOW
    ).compile(dialect=postgresql.dialect())
    assert published_sql.params["status"] is OutboxStatus.PUBLISHED
    assert published_sql.params["status_1"] is OutboxStatus.PROCESSING
    assert published_sql.params["locked_by_1"] == "relay-a"
    rescheduled_sql = outbox_reschedule_statement(
        uuid4(),
        worker_id="relay-a",
        next_attempt_at=_NOW,
        last_error="ConnectionError",
    ).compile(dialect=postgresql.dialect())
    assert "least(" in str(rescheduled_sql)
    assert rescheduled_sql.params["status"] is OutboxStatus.PENDING
    assert rescheduled_sql.params["least_1"] == 100


async def test_publish_commits_the_claim_before_the_broker_call() -> None:
    store = Store()
    message = _message()
    store.rows[message.id] = message
    clock = Clock()
    broker = RecordingPublisher(store)
    claimed = await _publisher(store, broker, clock).publish_batch()
    assert claimed == 1
    assert broker.depths == [0]
    assert broker.ids == [message.id]
    stored = store.rows[message.id]
    assert stored.status is OutboxStatus.PUBLISHED
    assert stored.published_at == _NOW
    assert stored.locked_by is None


async def test_batch_limit_and_other_event_types_stay_pending() -> None:
    store = Store()
    first, second, third = _message(), _message(), _message()
    future = _message(next_attempt_at=_NOW + timedelta(hours=1))
    webhook = _message(event_type=WEBHOOK_DELIVERY_REQUESTED)
    for row in (first, second, third, future, webhook):
        store.rows[row.id] = row
    broker = RecordingPublisher(store)
    claimed = await _publisher(store, broker, Clock(), batch_size=2).publish_batch()
    assert claimed == 2
    assert len(broker.ids) == 2
    pending_ids = {row.id for row in store.rows.values() if row.status is OutboxStatus.PENDING}
    assert future.id in pending_ids
    assert webhook.id in pending_ids
    assert len(pending_ids & {first.id, second.id, third.id}) == 1


async def test_broker_outage_schedules_backoff_without_losing_the_row() -> None:
    store = Store()
    message = _message()
    store.rows[message.id] = message
    clock = Clock()
    broker = RecordingPublisher(
        store,
        error=ConnectionError("amqp://payments:secret@rabbit:5672/"),
    )
    await _publisher(store, broker, clock).publish_batch()
    stored = store.rows[message.id]
    assert stored.status is OutboxStatus.PENDING
    assert stored.attempts == 1
    assert stored.next_attempt_at == _NOW + _BASE
    assert stored.locked_by is None
    assert stored.last_error == "ConnectionError"
    assert "secret" not in (stored.last_error or "")

    clock.current = stored.next_attempt_at
    broker.error = None
    await _publisher(store, broker, clock).publish_batch()
    assert store.rows[message.id].status is OutboxStatus.PUBLISHED
    assert broker.ids == [message.id, message.id]


async def test_second_failure_doubles_the_delay() -> None:
    store = Store()
    message = _message()
    store.rows[message.id] = message
    clock = Clock()
    broker = RecordingPublisher(store, error=TimeoutError("down"))
    publisher = _publisher(store, broker, clock)
    await publisher.publish_batch()
    clock.current = store.rows[message.id].next_attempt_at
    await publisher.publish_batch()
    stored = store.rows[message.id]
    assert stored.attempts == 2
    assert stored.next_attempt_at == clock.current + timedelta(seconds=2)


async def test_confirm_without_mark_is_published_again_after_the_lease() -> None:
    store = Store()
    message = _message()
    store.rows[message.id] = message
    clock = Clock()
    broker = RecordingPublisher(store)
    publisher = _publisher(store, broker, clock)

    async def fail_after_confirm(
        *, message_id: UUID, routing_key: str, payload: dict[str, object]
    ) -> None:
        await RecordingPublisher.publish(
            broker, message_id=message_id, routing_key=routing_key, payload=payload
        )
        store.fail_mark = len(broker.ids) == 1

    broker.publish = fail_after_confirm  # type: ignore[method-assign]
    await publisher.publish_batch()
    assert store.rows[message.id].status is OutboxStatus.PROCESSING
    assert broker.ids == [message.id]

    store.fail_mark = False
    clock.current = _NOW + _LEASE + timedelta(seconds=1)
    await publisher.publish_batch()
    assert broker.ids == [message.id, message.id]
    assert store.rows[message.id].status is OutboxStatus.PUBLISHED


async def test_lost_lease_is_not_rescheduled_by_the_old_worker() -> None:
    store = Store()
    message = _message()
    store.rows[message.id] = message
    broker = RecordingPublisher(store)

    async def steal(*, message_id: UUID, routing_key: str, payload: dict[str, object]) -> None:
        await RecordingPublisher.publish(
            broker, message_id=message_id, routing_key=routing_key, payload=payload
        )
        store.lose_lease = True

    broker.publish = steal  # type: ignore[method-assign]
    await _publisher(store, broker, Clock()).publish_batch()
    stored = store.rows[message.id]
    assert stored.status is OutboxStatus.PROCESSING
    assert stored.attempts == 0
    assert stored.locked_by == "relay-a"


async def test_relay_finishes_the_open_batch_and_then_stops() -> None:
    store = Store()
    message = _message()
    store.rows[message.id] = message
    stop = asyncio.Event()
    broker = RecordingPublisher(store)

    async def stop_during_publish(
        *, message_id: UUID, routing_key: str, payload: dict[str, object]
    ) -> None:
        stop.set()
        await RecordingPublisher.publish(
            broker, message_id=message_id, routing_key=routing_key, payload=payload
        )

    broker.publish = stop_during_publish  # type: ignore[method-assign]
    publisher = _publisher(store, broker, Clock())
    await OutboxRelay(publisher, poll_interval=timedelta(seconds=30)).run(stop)
    assert store.rows[message.id].status is OutboxStatus.PUBLISHED
    assert broker.ids == [message.id]


async def test_relay_waits_between_empty_batches(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging(make_settings(log_level="INFO", log_json=True))
    stop = asyncio.Event()

    class Flaky:
        def __init__(self) -> None:
            self.calls = 0

        async def publish_batch(self) -> int:
            self.calls += 1
            if self.calls == 1:
                raise RuntimeError("postgresql://user:secret@db/payments")
            stop.set()
            return 0

    flaky = Flaky()
    await OutboxRelay(flaky, poll_interval=timedelta(milliseconds=1)).run(stop)  # type: ignore[arg-type]
    assert flaky.calls == 2
    captured = capsys.readouterr().out
    assert "secret" not in captured
    assert "outbox_batch_failed" in captured
    assert "outbox_relay_stopped" in captured
