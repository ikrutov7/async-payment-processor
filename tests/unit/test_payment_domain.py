from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import uuid4

import pytest

from app.api.errors import http_status_for
from app.domain.entities.payment import Payment
from app.domain.enums.statuses import Currency, PaymentStatus
from app.domain.exceptions.payment import (
    GatewayUnavailable,
    IdempotencyConflict,
    InvalidPaymentTransition,
    PaymentNotFound,
    WebhookUrlMissing,
)
from app.domain.fingerprint import payment_request_hash
from app.domain.transitions import ensure_transition

_NOW = datetime(2026, 12, 14, 12, 0, tzinfo=UTC)
_HASH = "a" * 64
_REQUEST = "b" * 64


def _pending() -> Payment:
    payment, event = Payment.create(
        id=uuid4(),
        amount=Decimal("10.50"),
        currency=Currency.RUB,
        description="Order",
        metadata={"order": "1"},
        api_key_hash=_HASH,
        idempotency_key="key-1",
        request_hash=_REQUEST,
        webhook_url="https://merchant.example/hooks",
        created_at=_NOW,
    )
    assert event.as_payload()["currency"] == "RUB"
    return payment


def test_pending_payment_can_succeed_or_fail() -> None:
    succeeded, succeeded_event = _pending().succeed(_NOW + timedelta(seconds=2))
    failed, failed_event = _pending().fail(_NOW + timedelta(seconds=2), reason="declined")
    assert succeeded.status is PaymentStatus.SUCCEEDED
    assert succeeded.processed_at == _NOW + timedelta(seconds=2)
    assert succeeded_event.payment_id == succeeded.id
    assert failed.status is PaymentStatus.FAILED
    assert failed_event.reason == "declined"


def test_terminal_status_cannot_change() -> None:
    succeeded, _event = _pending().succeed(_NOW + timedelta(seconds=1))
    with pytest.raises(InvalidPaymentTransition):
        succeeded.succeed(_NOW + timedelta(seconds=2))
    with pytest.raises(InvalidPaymentTransition):
        succeeded.fail(_NOW + timedelta(seconds=2), reason="again")
    failed, _event = _pending().fail(_NOW + timedelta(seconds=1), reason="declined")
    with pytest.raises(InvalidPaymentTransition):
        failed.fail(_NOW + timedelta(seconds=2), reason="again")
    with pytest.raises(InvalidPaymentTransition):
        ensure_transition(PaymentStatus.FAILED, PaymentStatus.SUCCEEDED)


def test_payment_rejects_float_amount_and_a_move_before_creation() -> None:
    with pytest.raises(TypeError):
        Payment.create(
            id=uuid4(),
            amount=10.5,  # type: ignore[arg-type]
            currency=Currency.USD,
            description=None,
            metadata={},
            api_key_hash=_HASH,
            idempotency_key="key-1",
            request_hash=_REQUEST,
            webhook_url=None,
            created_at=_NOW,
        )
    with pytest.raises(ValueError):
        _pending().succeed(_NOW - timedelta(seconds=1))


def test_request_hash_depends_on_the_body_only() -> None:
    first = payment_request_hash(
        amount=Decimal("10.50"),
        currency=Currency.EUR,
        description="Order",
        metadata={"b": 1, "a": 2},
        webhook_url=None,
    )
    reordered = payment_request_hash(
        amount=Decimal("10.50"),
        currency=Currency.EUR,
        description="Order",
        metadata={"a": 2, "b": 1},
        webhook_url=None,
    )
    changed = payment_request_hash(
        amount=Decimal("10.51"),
        currency=Currency.EUR,
        description="Order",
        metadata={"a": 2, "b": 1},
        webhook_url=None,
    )
    assert first == reordered
    assert first != changed
    assert len(first) == 64


def test_domain_error_codes_map_to_http_statuses() -> None:
    assert http_status_for(PaymentNotFound("missing")) == 404
    assert http_status_for(IdempotencyConflict("used")) == 409
    assert http_status_for(InvalidPaymentTransition("no")) == 409
    assert http_status_for(GatewayUnavailable("down")) == 503
    assert http_status_for(WebhookUrlMissing("none")) == 422
