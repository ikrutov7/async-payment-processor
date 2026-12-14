import asyncio
import ipaddress
import json
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import httpx
import pytest

from app.application.interfaces.webhook import WebhookCall
from app.application.services.deliver_webhooks import (
    WebhookDispatcher,
    WebhookWorker,
    notification_body,
)
from app.application.services.webhook_policy import DeliveryOutcome, decide_attempt, retry_delay
from app.core.logging import configure_logging
from app.domain.entities.webhook_delivery import WebhookDelivery
from app.domain.enums.statuses import WebhookDeliveryStatus
from app.infrastructure.webhook.client import WebhookHttpClient
from app.infrastructure.webhook.ssrf import (
    DnsLookupError,
    UnsafeWebhookUrl,
    is_blocked_ip,
    parse_webhook_url,
)
from tests.conftest import make_settings

NOW = datetime(2026, 12, 14, 12, 0, tzinfo=UTC)
PUBLIC = ipaddress.IPv4Address("1.1.1.1")
OTHER = ipaddress.IPv4Address("8.8.8.8")


class Clock:
    def __init__(self, now: datetime = NOW) -> None:
        self.now_value = now

    def now(self) -> datetime:
        return self.now_value

    def advance(self, delay: timedelta) -> None:
        self.now_value += delay


class Store:
    def __init__(self) -> None:
        self.rows: dict[object, WebhookDelivery] = {}
        self.open = 0
        self.commits = 0
        self.crash_commit = 0
        self.lock = asyncio.Lock()


class Deliveries:
    def __init__(self, work: "MemoryWork") -> None:
        self._work = work

    async def claim_due(
        self, *, now: datetime, lease: timedelta, limit: int
    ) -> list[WebhookDelivery]:
        await self._work.store.lock.acquire()
        try:
            due = [row for row in self._work.store.rows.values() if _due(row, now)]
            due.sort(key=lambda row: (row.next_attempt_at, row.created_at, row.id))
            claimed: list[WebhookDelivery] = []
            for row in due[:limit]:
                updated = _replace(
                    row, status=WebhookDeliveryStatus.PROCESSING, locked_until=now + lease
                )
                self._work.store.rows[row.id] = updated
                claimed.append(updated)
            return claimed
        finally:
            self._work.store.lock.release()

    async def mark_delivered(
        self, delivery_id: object, *, locked_until: datetime, delivered_at: datetime
    ) -> bool:
        return _finish(
            self._work.store,
            delivery_id,
            locked_until,
            status=WebhookDeliveryStatus.SUCCEEDED,
            delivered_at=delivered_at,
            last_error=None,
            next_attempt_at=None,
        )

    async def reschedule(
        self,
        delivery_id: object,
        *,
        locked_until: datetime,
        next_attempt_at: datetime,
        last_error: str,
    ) -> bool:
        return _finish(
            self._work.store,
            delivery_id,
            locked_until,
            status=WebhookDeliveryStatus.PENDING,
            delivered_at=None,
            last_error=last_error,
            next_attempt_at=next_attempt_at,
        )

    async def mark_failed(
        self, delivery_id: object, *, locked_until: datetime, last_error: str
    ) -> bool:
        row = self._work.store.rows.get(delivery_id)
        if row is None:
            return False
        return _finish(
            self._work.store,
            delivery_id,
            locked_until,
            status=WebhookDeliveryStatus.FAILED,
            delivered_at=None,
            last_error=last_error,
            next_attempt_at=row.next_attempt_at,
        )


def _due(row: WebhookDelivery, now: datetime) -> bool:
    if row.status is WebhookDeliveryStatus.PENDING and row.next_attempt_at <= now:
        return True
    return (
        row.status is WebhookDeliveryStatus.PROCESSING
        and row.locked_until is not None
        and row.locked_until < now
    )


def _finish(
    store: Store,
    delivery_id: object,
    locked_until: datetime,
    *,
    status: WebhookDeliveryStatus,
    delivered_at: datetime | None,
    last_error: str | None,
    next_attempt_at: datetime | None,
) -> bool:
    row = store.rows.get(delivery_id)
    if (
        row is None
        or row.status is not WebhookDeliveryStatus.PROCESSING
        or row.locked_until != locked_until
    ):
        return False
    store.rows[delivery_id] = _replace(
        row,
        status=status,
        locked_until=None,
        delivered_at=delivered_at,
        last_error=last_error,
        attempts=row.attempts + 1,
        next_attempt_at=row.next_attempt_at if next_attempt_at is None else next_attempt_at,
    )
    return True


def _replace(row: WebhookDelivery, **changes: object) -> WebhookDelivery:
    values = {
        "id": row.id,
        "payment_id": row.payment_id,
        "event_id": row.event_id,
        "webhook_url": row.webhook_url,
        "payload": row.payload,
        "status": row.status,
        "attempts": row.attempts,
        "next_attempt_at": row.next_attempt_at,
        "locked_until": row.locked_until,
        "last_error": row.last_error,
        "created_at": row.created_at,
        "delivered_at": row.delivered_at,
    }
    values.update(changes)
    return WebhookDelivery(**values)  # type: ignore[arg-type]


class MemoryWork:
    def __init__(self, store: Store) -> None:
        self.store = store
        self.webhook_deliveries = Deliveries(self)
        self._committed = False
        self._snapshot: dict[object, WebhookDelivery] | None = None

    async def __aenter__(self) -> "MemoryWork":
        self.store.open += 1
        self._snapshot = dict(self.store.rows)
        return self

    async def __aexit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self.store.open -= 1
        if not self._committed and self._snapshot is not None:
            self.store.rows = self._snapshot

    async def commit(self) -> None:
        self.store.commits += 1
        if self.store.commits == self.store.crash_commit:
            raise RuntimeError("crash before mark")
        self._committed = True

    async def rollback(self) -> None:
        self._committed = False


class Factory:
    def __init__(self, store: Store) -> None:
        self.store = store

    def __call__(self) -> MemoryWork:
        return MemoryWork(self.store)


class ScriptedClient:
    def __init__(self, store: Store, results: list[object]) -> None:
        self.store = store
        self.results = results
        self.calls: list[tuple[str, bytes]] = []
        self.saw_open = False

    async def deliver(self, *, url: str, body: bytes, event_id: str) -> WebhookCall:
        if self.store.open:
            self.saw_open = True
        self.calls.append((event_id, body))
        item = self.results.pop(0)
        if isinstance(item, Exception):
            raise item
        return item  # type: ignore[return-value]


def _delivery(**overrides: object) -> WebhookDelivery:
    event_id = uuid4()
    values: dict[str, object] = {
        "id": uuid4(),
        "payment_id": uuid4(),
        "event_id": event_id,
        "webhook_url": "https://merchant.example/hooks",
        "payload": {
            "event_id": str(event_id),
            "event_type": "payment.succeeded",
            "payment_id": str(uuid4()),
            "status": "succeeded",
            "amount": "1500.50",
            "currency": "RUB",
            "processed_at": NOW.isoformat(),
        },
        "status": WebhookDeliveryStatus.PENDING,
        "attempts": 0,
        "next_attempt_at": NOW,
        "locked_until": None,
        "last_error": None,
        "created_at": NOW,
        "delivered_at": None,
    }
    values.update(overrides)
    return WebhookDelivery(**values)  # type: ignore[arg-type]


def _dispatcher(store: Store, client: ScriptedClient, clock: Clock) -> WebhookDispatcher:
    return WebhookDispatcher(
        Factory(store),
        client,
        clock,
        batch_size=10,
        lease=timedelta(seconds=30),
        max_attempts=3,
        backoff_base=timedelta(seconds=1),
        backoff_cap=timedelta(seconds=300),
    )


def test_policy_keeps_permanent_errors_from_retrying() -> None:
    assert (
        decide_attempt(attempts=0, max_attempts=3, status_code=204, error=None)
        is DeliveryOutcome.DELIVERED
    )
    assert (
        decide_attempt(attempts=0, max_attempts=3, status_code=404, error=None)
        is DeliveryOutcome.FAILED
    )
    assert (
        decide_attempt(attempts=0, max_attempts=3, status_code=422, error=None)
        is DeliveryOutcome.FAILED
    )
    assert (
        decide_attempt(attempts=0, max_attempts=3, status_code=408, error=None)
        is DeliveryOutcome.RETRY
    )
    assert (
        decide_attempt(attempts=0, max_attempts=3, status_code=429, error=None)
        is DeliveryOutcome.RETRY
    )
    assert (
        decide_attempt(attempts=0, max_attempts=3, status_code=503, error=None)
        is DeliveryOutcome.RETRY
    )
    assert (
        decide_attempt(attempts=2, max_attempts=3, status_code=503, error=None)
        is DeliveryOutcome.FAILED
    )
    assert (
        decide_attempt(attempts=0, max_attempts=3, status_code=None, error="unsafe_webhook_url")
        is DeliveryOutcome.FAILED
    )
    assert (
        decide_attempt(attempts=0, max_attempts=3, status_code=None, error="dns_error")
        is DeliveryOutcome.RETRY
    )
    assert (
        decide_attempt(attempts=0, max_attempts=3, status_code=None, error="connect_timeout")
        is DeliveryOutcome.RETRY
    )
    assert (
        decide_attempt(attempts=0, max_attempts=3, status_code=None, error="read_timeout")
        is DeliveryOutcome.RETRY
    )
    assert (
        decide_attempt(attempts=0, max_attempts=3, status_code=None, error="connection_error")
        is DeliveryOutcome.RETRY
    )
    assert retry_delay(0, base=timedelta(seconds=1), cap=timedelta(seconds=300)) == timedelta(
        seconds=1
    )
    assert retry_delay(1, base=timedelta(seconds=1), cap=timedelta(seconds=300)) == timedelta(
        seconds=2
    )


@pytest.mark.parametrize(
    "url",
    [
        "http://127.0.0.1/hook",
        "http://localhost/hook",
        "http://metadata.google.internal/computeMetadata/v1/",
        "http://169.254.169.254/latest/meta-data",
        "http://10.1.2.3/",
        "http://192.168.0.5/",
        "http://172.16.5.5/",
        "http://100.64.0.1/",
        "http://[::1]/hook",
        "http://[fe80::1]/hook",
        "http://[fc00::1]/hook",
        "http://2130706433/",
        "file:///etc/passwd",
        "gopher://example.com/",
        "http://user:secret@example.com/hook",
        "http://192.0.2.1/",
        "http://[2001:db8::1]/",
    ],
)
def test_ssrf_blocks_local_private_and_unexpected_urls(url: str) -> None:
    with pytest.raises(UnsafeWebhookUrl):
        parse_webhook_url(url)


def test_public_literal_is_allowed_and_special_use_flags_match() -> None:
    host, port, literal = parse_webhook_url("https://1.1.1.1/hook")
    assert host == "1.1.1.1"
    assert port == 443
    assert literal == PUBLIC
    assert is_blocked_ip(ipaddress.IPv4Address("8.8.8.8")) is False
    assert is_blocked_ip(ipaddress.ip_address("::ffff:127.0.0.1")) is True
    assert is_blocked_ip(ipaddress.ip_address("::ffff:8.8.8.8")) is False


class MapResolver:
    def __init__(
        self, mapping: dict[str, tuple[ipaddress.IPv4Address | ipaddress.IPv6Address, ...]]
    ) -> None:
        self.mapping = mapping
        self.calls: list[str] = []

    async def resolve(
        self, host: str, port: int
    ) -> tuple[ipaddress.IPv4Address | ipaddress.IPv6Address, ...]:
        self.calls.append(host)
        if host not in self.mapping:
            raise DnsLookupError
        return self.mapping[host]


def _client(
    handler, resolver: MapResolver, *, secret: str = "test-secret", redirects: int = 2
) -> WebhookHttpClient:
    return WebhookHttpClient(
        httpx.AsyncClient(transport=httpx.MockTransport(handler), follow_redirects=False),
        resolver,
        Clock(datetime.fromtimestamp(1700000000, UTC)),
        secret=secret,
        max_redirects=redirects,
    )


async def test_client_pins_dns_and_signs_the_stable_body() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(204)

    resolver = MapResolver({"merchant.example": (PUBLIC, PUBLIC)})
    body = b'{"status":"succeeded"}'
    client = _client(handler, resolver)
    result = await client.deliver(
        url="https://merchant.example/hooks", body=body, event_id="wh_123"
    )
    await client.aclose()
    assert result.status_code == 204
    assert resolver.calls == ["merchant.example"]
    assert seen[0].url.host == "1.1.1.1"
    assert seen[0].headers["host"] == "merchant.example"
    assert seen[0].headers["x-webhook-id"] == "wh_123"
    assert seen[0].headers["x-webhook-signature"] == (
        "v1=8fe9ceea1a12461c32bfa4bc8cb406d47c8aacfda2704f733b5fd123a47da4ce"
    )
    assert seen[0].extensions["sni_hostname"] == "merchant.example"


async def test_client_rejects_a_mixed_dns_answer_and_timeouts() -> None:
    def unused(request: httpx.Request) -> httpx.Response:
        raise AssertionError(request.url)

    mixed = MapResolver({"merchant.example": (PUBLIC, ipaddress.IPv4Address("10.0.0.1"))})
    client = _client(unused, mixed)
    blocked = await client.deliver(url="https://merchant.example/hooks", body=b"{}", event_id="id")
    assert blocked.error == "unsafe_webhook_url"
    assert mixed.calls == ["merchant.example"]

    def timeout(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectTimeout("timed out")

    connect = _client(timeout, MapResolver({"merchant.example": (PUBLIC,)}))
    assert (
        await connect.deliver(url="https://merchant.example/hooks", body=b"{}", event_id="id")
    ).error == ("connect_timeout")

    def read_timeout(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("timed out")

    reading = _client(read_timeout, MapResolver({"merchant.example": (PUBLIC,)}))
    assert (
        await reading.deliver(url="https://merchant.example/hooks", body=b"{}", event_id="id")
    ).error == ("read_timeout")

    def broken(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused")

    down = _client(broken, MapResolver({"merchant.example": (PUBLIC,)}))
    assert (
        await down.deliver(url="https://merchant.example/hooks", body=b"{}", event_id="id")
    ).error == ("connection_error")
    missing = _client(unused, MapResolver({}))
    assert (
        await missing.deliver(url="https://merchant.example/hooks", body=b"{}", event_id="id")
    ).error == ("dns_error")
    await connect.aclose()
    await reading.aclose()
    await down.aclose()
    await missing.aclose()
    await client.aclose()


async def test_redirect_to_a_private_address_is_not_requested() -> None:
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.host)
        if len(seen) == 1:
            return httpx.Response(307, headers={"location": "http://127.0.0.1/steal"})
        return httpx.Response(204)

    resolver = MapResolver({"merchant.example": (PUBLIC,)})
    client = _client(handler, resolver)
    result = await client.deliver(url="https://merchant.example/hooks", body=b"{}", event_id="id")
    await client.aclose()
    assert result.error == "unsafe_webhook_url"
    assert seen == ["1.1.1.1"]


async def test_redirect_limit_and_a_safe_hop() -> None:
    seen: list[str] = []

    def limited(request: httpx.Request) -> httpx.Response:
        seen.append(str(request.url.host))
        return httpx.Response(307, headers={"location": f"https://merchant.example/h{len(seen)}"})

    resolver = MapResolver({"merchant.example": (PUBLIC,)})
    client = _client(limited, resolver, redirects=2)
    result = await client.deliver(url="https://merchant.example/hooks", body=b"{}", event_id="id")
    await client.aclose()
    assert result.error == "redirect_limit"
    assert seen == ["1.1.1.1", "1.1.1.1", "1.1.1.1"]

    hops: list[str] = []

    def follow(request: httpx.Request) -> httpx.Response:
        hops.append(request.url.host)
        if len(hops) == 1:
            return httpx.Response(308, headers={"location": "https://other.example/hooks"})
        return httpx.Response(200)

    other = MapResolver({"merchant.example": (PUBLIC,), "other.example": (OTHER,)})
    follower = _client(follow, other)
    followed = await follower.deliver(
        url="https://merchant.example/hooks", body=b"{}", event_id="id"
    )
    await follower.aclose()
    assert followed.status_code == 200
    assert hops == ["1.1.1.1", "8.8.8.8"]
    assert other.calls == ["merchant.example", "other.example"]


async def test_success_sends_the_snapshot_outside_the_transaction() -> None:
    store = Store()
    delivery = _delivery()
    store.rows[delivery.id] = delivery
    client = ScriptedClient(store, [WebhookCall(status_code=200)])
    clock = Clock()
    await _dispatcher(store, client, clock).deliver_batch()
    stored = store.rows[delivery.id]
    body = json.loads(client.calls[0][1])
    assert client.saw_open is False
    assert client.calls[0][0] == str(delivery.event_id)
    assert body["event_id"] == str(delivery.event_id)
    assert body["amount"] == "1500.50"
    assert set(body) == {
        "event_id",
        "event_type",
        "payment_id",
        "status",
        "amount",
        "currency",
        "processed_at",
    }
    assert stored.status is WebhookDeliveryStatus.SUCCEEDED
    assert stored.attempts == 1
    assert stored.locked_until is None
    assert notification_body(delivery.payload) == client.calls[0][1]


async def test_permanent_http_error_does_not_schedule_another_try() -> None:
    store = Store()
    delivery = _delivery()
    store.rows[delivery.id] = delivery
    client = ScriptedClient(store, [WebhookCall(status_code=404), WebhookCall(status_code=200)])
    clock = Clock()
    dispatcher = _dispatcher(store, client, clock)
    await dispatcher.deliver_batch()
    clock.advance(timedelta(hours=1))
    await dispatcher.deliver_batch()
    assert len(client.calls) == 1
    assert store.rows[delivery.id].status is WebhookDeliveryStatus.FAILED
    assert store.rows[delivery.id].attempts == 1
    assert store.rows[delivery.id].last_error == "http_404"


async def test_server_error_uses_backoff_and_stops_after_three_attempts() -> None:
    store = Store()
    delivery = _delivery()
    store.rows[delivery.id] = delivery
    client = ScriptedClient(store, [WebhookCall(status_code=500) for _ in range(3)])
    clock = Clock()
    dispatcher = _dispatcher(store, client, clock)
    await dispatcher.deliver_batch()
    assert store.rows[delivery.id].status is WebhookDeliveryStatus.PENDING
    assert store.rows[delivery.id].attempts == 1
    assert store.rows[delivery.id].next_attempt_at == NOW + timedelta(seconds=1)
    clock.advance(timedelta(seconds=1))
    await dispatcher.deliver_batch()
    assert store.rows[delivery.id].attempts == 2
    assert store.rows[delivery.id].next_attempt_at == NOW + timedelta(seconds=1) + timedelta(
        seconds=2
    )
    clock.advance(timedelta(seconds=2))
    await dispatcher.deliver_batch()
    assert len(client.calls) == 3
    assert store.rows[delivery.id].status is WebhookDeliveryStatus.FAILED
    assert store.rows[delivery.id].attempts == 3
    assert {call[0] for call in client.calls} == {str(delivery.event_id)}


async def test_crash_before_send_is_retried_without_burning_an_attempt() -> None:
    store = Store()
    delivery = _delivery()
    store.rows[delivery.id] = delivery
    clock = Clock()
    async with MemoryWork(store) as work:
        claimed = await work.webhook_deliveries.claim_due(
            now=clock.now(), lease=timedelta(seconds=30), limit=10
        )
        await work.commit()
    assert claimed[0].attempts == 0
    assert store.rows[delivery.id].status is WebhookDeliveryStatus.PROCESSING
    clock.advance(timedelta(seconds=31))
    client = ScriptedClient(store, [WebhookCall(status_code=200)])
    await _dispatcher(store, client, clock).deliver_batch()
    assert len(client.calls) == 1
    assert store.rows[delivery.id].status is WebhookDeliveryStatus.SUCCEEDED
    assert store.rows[delivery.id].attempts == 1


async def test_crash_after_the_response_and_before_mark_sends_the_same_event_again() -> None:
    store = Store()
    store.crash_commit = 2
    delivery = _delivery()
    store.rows[delivery.id] = delivery
    clock = Clock()
    client = ScriptedClient(store, [WebhookCall(status_code=200), WebhookCall(status_code=200)])
    dispatcher = _dispatcher(store, client, clock)
    await dispatcher.deliver_batch()
    assert store.rows[delivery.id].status is WebhookDeliveryStatus.PROCESSING
    assert store.rows[delivery.id].attempts == 0
    clock.advance(timedelta(seconds=31))
    store.crash_commit = 0
    await dispatcher.deliver_batch()
    assert [event_id for event_id, _body in client.calls] == [
        str(delivery.event_id),
        str(delivery.event_id),
    ]
    assert store.rows[delivery.id].status is WebhookDeliveryStatus.SUCCEEDED
    assert store.rows[delivery.id].attempts == 1


async def test_lost_lease_does_not_overwrite_the_other_worker() -> None:
    store = Store()
    delivery = _delivery()
    store.rows[delivery.id] = delivery

    class Stealing(ScriptedClient):
        async def deliver(self, *, url: str, body: bytes, event_id: str) -> WebhookCall:
            current = self.store.rows[delivery.id]
            assert current.locked_until is not None
            self.store.rows[delivery.id] = _replace(
                current, locked_until=current.locked_until + timedelta(seconds=5)
            )
            return await super().deliver(url=url, body=body, event_id=event_id)

    client = Stealing(store, [WebhookCall(status_code=200)])
    await _dispatcher(store, client, Clock()).deliver_batch()
    assert store.rows[delivery.id].status is WebhookDeliveryStatus.PROCESSING
    assert store.rows[delivery.id].attempts == 0


async def test_worker_finishes_the_batch_after_stop_and_hides_exception_text(
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging(make_settings(log_level="INFO", log_json=True))
    store = Store()
    delivery = _delivery()
    store.rows[delivery.id] = delivery
    started = asyncio.Event()

    class Waiting(ScriptedClient):
        async def deliver(self, *, url: str, body: bytes, event_id: str) -> WebhookCall:
            started.set()
            await asyncio.sleep(0)
            raise RuntimeError("https://user:secret@merchant.example/hooks")

    client = Waiting(store, [])
    clock = Clock()
    worker = WebhookWorker(_dispatcher(store, client, clock), poll_interval=timedelta(seconds=30))
    stop = asyncio.Event()

    async def stop_soon() -> None:
        await started.wait()
        stop.set()

    await asyncio.gather(worker.run(stop), stop_soon())
    captured = capsys.readouterr().out
    assert "secret" not in captured
    assert "webhook_worker_stopped" in captured
    assert store.rows[delivery.id].status is WebhookDeliveryStatus.PENDING
    assert store.rows[delivery.id].last_error == "RuntimeError"
