from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import uuid4

import pytest
from sqlalchemy import CheckConstraint, UniqueConstraint
from sqlalchemy.dialects import postgresql

from app.domain.entities.outbox import OutboxMessage
from app.domain.entities.payment import Payment
from app.domain.enums.statuses import Currency, OutboxStatus, PaymentStatus, WebhookDeliveryStatus
from app.infrastructure.database.models.outbox import OutboxModel
from app.infrastructure.database.models.payment import PaymentModel
from app.infrastructure.database.models.processed_event import ProcessedEventModel
from app.infrastructure.database.models.webhook_delivery import WebhookDeliveryModel
from app.infrastructure.database.repositories.outbox import outbox_claim_statement
from app.infrastructure.database.repositories.payments import payment_for_update_statement
from app.infrastructure.database.repositories.webhook_deliveries import webhook_claim_statement


def _checks(table) -> str:
    return " ".join(
        str(constraint.sqltext)
        for constraint in table.constraints
        if isinstance(constraint, CheckConstraint)
    )


def test_idempotency_is_unique_per_api_key_hash() -> None:
    uniques = [
        constraint
        for constraint in PaymentModel.__table__.constraints
        if isinstance(constraint, UniqueConstraint)
    ]
    assert [tuple(column.name for column in constraint.columns) for constraint in uniques] == [
        ("api_key_hash", "idempotency_key")
    ]
    unique_indexes = [index for index in PaymentModel.__table__.indexes if index.unique]
    assert unique_indexes == []


def test_status_checks_list_every_enum_value() -> None:
    payments = _checks(PaymentModel.__table__)
    outbox = _checks(OutboxModel.__table__)
    deliveries = _checks(WebhookDeliveryModel.__table__)
    for value in Currency:
        assert f"'{value.value}'" in payments
    for value in PaymentStatus:
        assert f"'{value.value}'" in payments
    for value in OutboxStatus:
        assert f"'{value.value}'" in outbox
    for value in WebhookDeliveryStatus:
        assert f"'{value.value}'" in deliveries


def test_processed_event_id_is_the_primary_key() -> None:
    primary = ProcessedEventModel.__table__.primary_key
    assert tuple(column.name for column in primary.columns) == ("event_id",)
    assert "ix_processed_events_payment_id" in {
        index.name for index in ProcessedEventModel.__table__.indexes
    }


def test_payment_lock_waits_instead_of_skipping() -> None:
    compiled = str(payment_for_update_statement(uuid4()).compile(dialect=postgresql.dialect()))
    assert "FOR UPDATE" in compiled
    assert "SKIP LOCKED" not in compiled


def test_claim_statements_skip_locked_rows() -> None:
    now = datetime(2026, 12, 14, tzinfo=UTC)
    for statement in (
        outbox_claim_statement(now=now, limit=10),
        webhook_claim_statement(now=now, limit=10),
    ):
        compiled = str(statement.compile(dialect=postgresql.dialect()))
        assert "FOR UPDATE SKIP LOCKED" in compiled
        assert statement._for_update_arg.skip_locked is True


def test_payment_rejects_float_amount_and_bad_values() -> None:
    now = datetime(2026, 12, 14, tzinfo=UTC)
    base = {
        "id": uuid4(),
        "amount": Decimal("10.00"),
        "currency": Currency.RUB,
        "description": "Order",
        "metadata": {},
        "status": PaymentStatus.PENDING,
        "api_key_hash": "a" * 64,
        "idempotency_key": "key-1",
        "request_hash": "b" * 64,
        "webhook_url": None,
        "created_at": now,
        "processed_at": None,
    }
    with pytest.raises(TypeError):
        Payment(**{**base, "amount": 10.5})
    with pytest.raises(TypeError):
        Payment(**{**base, "currency": "GBP"})
    with pytest.raises(ValueError):
        Payment(**{**base, "created_at": datetime(2026, 12, 14)})


def test_outbox_pending_cannot_hold_a_lease() -> None:
    now = datetime(2026, 12, 14, tzinfo=UTC)
    with pytest.raises(ValueError):
        OutboxMessage(
            id=uuid4(),
            aggregate_id=uuid4(),
            event_type="payment.processing_requested",
            payload={},
            status=OutboxStatus.PENDING,
            attempts=0,
            next_attempt_at=now,
            locked_until=now + timedelta(seconds=30),
            locked_by="relay",
            last_error=None,
            created_at=now,
            published_at=None,
        )
