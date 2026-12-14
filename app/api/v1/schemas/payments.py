import json
import re
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.application.dto.payments import CreatePaymentCommand
from app.domain.entities.payment import Payment
from app.domain.enums.statuses import Currency, PaymentStatus
from app.domain.validation import require_http_url, require_money

_AMOUNT = r"^\d{1,16}(\.\d{1,2})?$"
_AMOUNT_ERROR = "amount must be a positive decimal string with at most 2 decimal places"
_METADATA_LIMIT = 16384


class CreatePaymentBody(BaseModel):
    """JSON body for ``POST /api/v1/payments``. Amount is a decimal string."""

    model_config = ConfigDict(extra="forbid")

    amount: Decimal
    currency: Currency
    description: str | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)
    webhook_url: str | None = None

    @field_validator("amount", mode="before")
    @classmethod
    def amount_is_a_decimal_string(cls, value: object) -> Decimal:
        if isinstance(value, bool) or not isinstance(value, str):
            raise ValueError(_AMOUNT_ERROR)
        if re.fullmatch(_AMOUNT, value) is None:
            raise ValueError(_AMOUNT_ERROR)
        try:
            amount = Decimal(value)
        except InvalidOperation as exc:
            raise ValueError(_AMOUNT_ERROR) from exc
        return require_money(amount)

    @field_validator("description")
    @classmethod
    def description_is_bounded(cls, value: str | None) -> str | None:
        if value is None:
            return None
        if not value.strip() or len(value) > 512:
            raise ValueError("description must be a non-blank string of at most 512 characters")
        return value

    @field_validator("metadata")
    @classmethod
    def metadata_is_a_json_object(cls, value: object) -> dict[str, Any]:
        if not isinstance(value, dict):
            raise ValueError("metadata must be a JSON object")
        try:
            encoded = json.dumps(value, ensure_ascii=False).encode()
        except (TypeError, ValueError) as exc:
            raise ValueError("metadata must contain only JSON values") from exc
        if len(encoded) > _METADATA_LIMIT:
            raise ValueError("metadata must be at most 16384 bytes")
        return value

    @field_validator("webhook_url")
    @classmethod
    def webhook_url_is_http(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return require_http_url(value, field="webhook_url")

    def to_command(self, *, api_key_hash: str, idempotency_key: str) -> CreatePaymentCommand:
        return CreatePaymentCommand(
            api_key_hash=api_key_hash,
            idempotency_key=idempotency_key,
            amount=self.amount,
            currency=self.currency,
            description=self.description,
            metadata=self.metadata,
            webhook_url=self.webhook_url,
        )


class PaymentAccepted(BaseModel):
    payment_id: UUID
    status: PaymentStatus
    created_at: datetime

    @classmethod
    def from_payment(cls, payment: Payment) -> "PaymentAccepted":
        return cls(
            payment_id=payment.id,
            status=payment.status,
            created_at=payment.created_at,
        )


class PaymentView(BaseModel):
    payment_id: UUID
    amount: str
    currency: Currency
    description: str | None
    metadata: dict[str, Any]
    status: PaymentStatus
    created_at: datetime
    processed_at: datetime | None

    @classmethod
    def from_payment(cls, payment: Payment) -> "PaymentView":
        return cls(
            payment_id=payment.id,
            amount=format(payment.amount, "f"),
            currency=payment.currency,
            description=payment.description,
            metadata=payment.metadata,
            status=payment.status,
            created_at=payment.created_at,
            processed_at=payment.processed_at,
        )
