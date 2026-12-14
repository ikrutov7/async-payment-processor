from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

import pytest
from httpx import ASGITransport, AsyncClient

from app.api.v1.dependencies.services import get_create_payment_service, get_payment_reader
from app.application.dto.payments import CreatePaymentCommand
from app.core.config import Settings
from app.core.security import hash_api_key
from app.domain.entities.payment import Payment
from app.domain.enums.statuses import Currency
from app.domain.exceptions.payment import IdempotencyConflict, PaymentNotFound
from app.main import create_app

_NOW = datetime(2026, 12, 14, 15, 0, tzinfo=UTC)
_BODY = {
    "amount": "1500.50",
    "currency": "RUB",
    "description": "Order payment",
    "metadata": {"order_id": "12345"},
    "webhook_url": "https://example.com/webhook",
}


class FakeCreate:
    def __init__(self) -> None:
        self.commands: list[CreatePaymentCommand] = []

    async def execute(self, command: CreatePaymentCommand) -> Payment:
        self.commands.append(command)
        if command.idempotency_key == "conflict":
            raise IdempotencyConflict("idempotency key was already used with a different request")
        payment, _event = Payment.create(
            id=uuid4(),
            amount=command.amount,
            currency=command.currency,
            description=command.description,
            metadata=command.metadata,
            api_key_hash=command.api_key_hash,
            idempotency_key=command.idempotency_key,
            request_hash="c" * 64,
            webhook_url=command.webhook_url,
            created_at=_NOW,
        )
        return payment


class FakeReader:
    def __init__(self, payment: Payment) -> None:
        self.payment = payment

    async def execute(self, payment_id: object, *, api_key_hash: str) -> Payment:
        if payment_id != self.payment.id or api_key_hash != self.payment.api_key_hash:
            raise PaymentNotFound("payment was not found")
        return self.payment


def _headers(key: str = "test-client-key", idempotency: str = "order-12345") -> dict[str, str]:
    return {"X-API-Key": key, "Idempotency-Key": idempotency}


@pytest.fixture
async def api(settings: Settings):
    payment, _event = Payment.create(
        id=uuid4(),
        amount=Decimal("1500.50"),
        currency=Currency.RUB,
        description="Order payment",
        metadata={"order_id": "12345"},
        api_key_hash=hash_api_key("test-client-key", pepper="test-pepper"),
        idempotency_key="order-12345",
        request_hash="c" * 64,
        webhook_url="https://example.com/webhook",
        created_at=_NOW,
    )
    create = FakeCreate()
    application = create_app(settings)
    application.dependency_overrides[get_create_payment_service] = lambda: create
    application.dependency_overrides[get_payment_reader] = lambda: FakeReader(payment)
    async with application.router.lifespan_context(application):
        transport = ASGITransport(app=application, raise_app_exceptions=False)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            client.create_service = create  # type: ignore[attr-defined]
            client.payment_id = payment.id  # type: ignore[attr-defined]
            yield client


async def test_create_accepts_a_decimal_string_and_passes_the_key_hash(api: AsyncClient) -> None:
    response = await api.post("/api/v1/payments", headers=_headers(), json=_BODY)
    assert response.status_code == 202
    body = response.json()
    assert body["status"] == "pending"
    assert body["created_at"].startswith("2026-12-14T15:00:00")
    command = api.create_service.commands[0]  # type: ignore[attr-defined]
    assert command.amount == Decimal("1500.50")
    assert command.api_key_hash == hash_api_key("test-client-key", pepper="test-pepper")
    assert command.idempotency_key == "order-12345"
    assert "test-client-key" not in response.text


async def test_duplicate_body_conflict_is_409(api: AsyncClient) -> None:
    response = await api.post(
        "/api/v1/payments",
        headers=_headers(idempotency="conflict"),
        json=_BODY,
    )
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "idempotency_conflict"


@pytest.mark.parametrize(
    "payload",
    [
        {**_BODY, "amount": 1500.50},
        {**_BODY, "amount": "0.00"},
        {**_BODY, "amount": "-1.00"},
        {**_BODY, "amount": "1.001"},
        {**_BODY, "currency": "GBP"},
        {**_BODY, "description": " "},
        {**_BODY, "description": "x" * 513},
        {**_BODY, "metadata": ["12345"]},
        {**_BODY, "webhook_url": "ftp://example.com/hook"},
        {**_BODY, "extra": "no"},
    ],
)
async def test_invalid_payment_json_is_422(api: AsyncClient, payload: dict[str, object]) -> None:
    response = await api.post("/api/v1/payments", headers=_headers(), json=payload)
    assert response.status_code == 422
    assert response.json()["error"]["code"] == "validation_error"
    assert "test-client-key" not in response.text


async def test_missing_idempotency_key_is_422(api: AsyncClient) -> None:
    response = await api.post(
        "/api/v1/payments",
        headers={"X-API-Key": "test-client-key"},
        json=_BODY,
    )
    assert response.status_code == 422


async def test_unknown_or_missing_api_key_is_401(api: AsyncClient) -> None:
    unknown = await api.post(
        "/api/v1/payments",
        headers=_headers(key="super-secret-value"),
        json=_BODY,
    )
    missing = await api.post(
        "/api/v1/payments",
        headers={"Idempotency-Key": "order-12345"},
        json=_BODY,
    )
    assert unknown.status_code == 401
    assert missing.status_code == 401
    assert unknown.json()["error"]["code"] == "unauthorized"
    assert unknown.headers["www-authenticate"] == "ApiKey"
    assert "super-secret-value" not in unknown.text


async def test_get_returns_the_payment_for_its_client(api: AsyncClient) -> None:
    response = await api.get(
        f"/api/v1/payments/{api.payment_id}",  # type: ignore[attr-defined]
        headers={"X-API-Key": "test-client-key"},
    )
    assert response.status_code == 200
    body = response.json()
    assert body["amount"] == "1500.50"
    assert body["currency"] == "RUB"
    assert body["description"] == "Order payment"
    assert body["metadata"] == {"order_id": "12345"}
    assert body["status"] == "pending"
    assert body["processed_at"] is None
    hidden = await api.get(
        f"/api/v1/payments/{api.payment_id}",  # type: ignore[attr-defined]
        headers={"X-API-Key": "other-client-key"},
    )
    assert hidden.status_code == 404
    assert hidden.json()["error"]["code"] == "payment_not_found"
