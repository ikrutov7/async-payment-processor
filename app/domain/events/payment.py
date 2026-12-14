from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from uuid import UUID

from app.domain.enums.statuses import Currency
from app.domain.validation import require_aware, require_money

PAYMENT_PROCESSING_REQUESTED = "payment.processing_requested"
PAYMENT_SUCCEEDED = "payment.succeeded"
PAYMENT_FAILED = "payment.failed"
WEBHOOK_DELIVERY_REQUESTED = "webhook.delivery_requested"


@dataclass(frozen=True, slots=True)
class PaymentCreated:
    """A pending payment was recorded and can be sent to the processor."""

    payment_id: UUID
    amount: Decimal
    currency: Currency
    occurred_at: datetime

    def __post_init__(self) -> None:
        object.__setattr__(self, "amount", require_money(self.amount))
        if not isinstance(self.currency, Currency):
            raise TypeError("currency must be a Currency")
        object.__setattr__(
            self, "occurred_at", require_aware(self.occurred_at, field="occurred_at")
        )

    def as_payload(self) -> dict[str, str]:
        return {
            "payment_id": str(self.payment_id),
            "amount": format(self.amount, "f"),
            "currency": self.currency.value,
            "occurred_at": self.occurred_at.isoformat(),
        }


@dataclass(frozen=True, slots=True)
class PaymentSucceeded:
    payment_id: UUID
    occurred_at: datetime

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "occurred_at", require_aware(self.occurred_at, field="occurred_at")
        )


@dataclass(frozen=True, slots=True)
class PaymentFailed:
    payment_id: UUID
    occurred_at: datetime
    reason: str

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "occurred_at", require_aware(self.occurred_at, field="occurred_at")
        )
        if not isinstance(self.reason, str) or not self.reason.strip() or len(self.reason) > 2000:
            raise ValueError("reason must be a non-blank string of at most 2000 characters")
