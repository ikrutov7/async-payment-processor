from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from uuid import UUID

from app.domain.enums.statuses import Currency, PaymentStatus
from app.domain.validation import (
    JsonObject,
    require_aware,
    require_http_url,
    require_idempotency_key,
    require_json_object,
    require_money,
    require_sha256,
)


@dataclass(frozen=True, slots=True)
class Payment:
    """Durable payment record.

    ``api_key_hash`` is the scope of ``idempotency_key``. The raw API key is
    never stored. ``processed_at`` is set only for a terminal status.
    """

    id: UUID
    amount: Decimal
    currency: Currency
    description: str | None
    metadata: JsonObject
    status: PaymentStatus
    api_key_hash: str
    idempotency_key: str
    request_hash: str
    webhook_url: str | None
    created_at: datetime
    processed_at: datetime | None

    def __post_init__(self) -> None:
        if not isinstance(self.currency, Currency):
            raise TypeError("currency must be a Currency")
        if not isinstance(self.status, PaymentStatus):
            raise TypeError("status must be a PaymentStatus")
        object.__setattr__(self, "amount", require_money(self.amount))
        object.__setattr__(self, "metadata", require_json_object(self.metadata, field="metadata"))
        object.__setattr__(
            self,
            "api_key_hash",
            require_sha256(self.api_key_hash, field="api_key_hash"),
        )
        object.__setattr__(self, "idempotency_key", require_idempotency_key(self.idempotency_key))
        object.__setattr__(
            self,
            "request_hash",
            require_sha256(self.request_hash, field="request_hash"),
        )
        object.__setattr__(self, "created_at", require_aware(self.created_at, field="created_at"))
        description = self.description
        if description is not None and (
            not isinstance(description, str) or not description.strip()
        ):
            raise ValueError(
                "description must be null or a non-blank string of at most 512 characters"
            )
        if description is not None and len(description) > 512:
            raise ValueError("description must be at most 512 characters")
        if self.webhook_url is not None:
            object.__setattr__(
                self,
                "webhook_url",
                require_http_url(self.webhook_url, field="webhook_url"),
            )
        if self.status is PaymentStatus.PENDING:
            if self.processed_at is not None:
                raise ValueError("pending payment cannot have processed_at")
            return
        if self.processed_at is None:
            raise ValueError("terminal payment requires processed_at")
        object.__setattr__(
            self, "processed_at", require_aware(self.processed_at, field="processed_at")
        )
        if self.processed_at < self.created_at:
            raise ValueError("processed_at cannot be earlier than created_at")
