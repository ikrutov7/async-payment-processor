import asyncio
import os
import subprocess
import sys
from collections.abc import AsyncIterator
from pathlib import Path
from uuid import uuid4

import pytest
from httpx import ASGITransport, AsyncClient
from pydantic import SecretStr
from sqlalchemy import text

from app.core.config import Settings
from app.infrastructure.database.session import create_database_engine, create_session_factory
from app.main import create_app

pytestmark = pytest.mark.integration

_BODY = {
    "amount": "1500.50",
    "currency": "RUB",
    "description": "Order payment",
    "metadata": {"order_id": "12345"},
    "webhook_url": "https://example.com/webhook",
}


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
    completed = subprocess.run(
        [str(alembic), "upgrade", "head"],
        check=False,
        capture_output=True,
        text=True,
        env={
            **os.environ,
            "DATABASE_URL": database_url,
            "ENVIRONMENT": "test",
            "API_KEY_PEPPER": "test-pepper",
        },
    )
    assert completed.returncode == 0, completed.stderr


@pytest.fixture
async def http(database_url: str) -> AsyncIterator[tuple[AsyncClient, Settings]]:
    settings = Settings(
        environment="test",
        log_level="ERROR",
        database_url=database_url,
        api_key_pepper=SecretStr("test-pepper"),
        api_keys=[SecretStr("client-a"), SecretStr("client-b")],
        db_connect_timeout_seconds=3,
        _env_file=None,
    )
    application = create_app(settings)
    async with application.router.lifespan_context(application):
        transport = ASGITransport(app=application, raise_app_exceptions=False)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            yield client, settings


def _headers(key: str, idempotency: str) -> dict[str, str]:
    return {"X-API-Key": key, "Idempotency-Key": idempotency}


async def _counts(settings: Settings, *, idempotency_key: str, payment_id: str) -> tuple[int, int]:
    engine = create_database_engine(settings)
    factory = create_session_factory(engine)
    try:
        async with factory() as session:
            payments = await session.scalar(
                text("SELECT count(*) FROM payments WHERE idempotency_key = :idempotency_key"),
                {"idempotency_key": idempotency_key},
            )
            outbox = await session.scalar(
                text("SELECT count(*) FROM outbox WHERE aggregate_id = :payment_id"),
                {"payment_id": payment_id},
            )
        return int(payments or 0), int(outbox or 0)
    finally:
        await engine.dispose()


async def test_create_is_idempotent_and_writes_payment_with_outbox(
    http: tuple[AsyncClient, Settings],
) -> None:
    client, settings = http
    key = f"order-{uuid4()}"
    headers = _headers("client-a", key)
    created = await client.post("/api/v1/payments", headers=headers, json=_BODY)
    assert created.status_code == 202
    payment_id = created.json()["payment_id"]
    assert created.json()["status"] == "pending"

    replay = await client.post("/api/v1/payments", headers=headers, json=_BODY)
    assert replay.status_code == 202
    assert replay.json()["payment_id"] == payment_id

    conflict = await client.post(
        "/api/v1/payments",
        headers=headers,
        json={**_BODY, "amount": "1500.51"},
    )
    assert conflict.status_code == 409
    assert conflict.json()["error"]["code"] == "idempotency_conflict"

    loaded = await client.get(f"/api/v1/payments/{payment_id}", headers={"X-API-Key": "client-a"})
    assert loaded.status_code == 200
    assert loaded.json()["amount"] == "1500.50"
    assert loaded.json()["processed_at"] is None
    hidden = await client.get(f"/api/v1/payments/{payment_id}", headers={"X-API-Key": "client-b"})
    assert hidden.status_code == 404

    other = await client.post("/api/v1/payments", headers=_headers("client-b", key), json=_BODY)
    assert other.status_code == 202
    assert other.json()["payment_id"] != payment_id

    payments, outbox = await _counts(settings, idempotency_key=key, payment_id=payment_id)
    assert payments == 2
    assert outbox == 1


async def test_parallel_creates_with_one_key_store_one_payment(
    http: tuple[AsyncClient, Settings],
) -> None:
    client, settings = http
    key = f"order-{uuid4()}"
    headers = _headers("client-a", key)

    async def send() -> tuple[int, str]:
        response = await client.post("/api/v1/payments", headers=headers, json=_BODY)
        body = response.json()
        payment_id = body.get("payment_id", "")
        return response.status_code, payment_id

    first, second = await asyncio.gather(send(), send())
    assert first[0] == 202
    assert second[0] == 202
    assert first[1] == second[1]
    payments, outbox = await _counts(settings, idempotency_key=key, payment_id=first[1])
    assert payments == 1
    assert outbox == 1
