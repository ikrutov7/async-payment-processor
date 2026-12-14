from dataclasses import dataclass
from decimal import Decimal

from app.domain.enums.statuses import Currency
from app.domain.validation import JsonObject


@dataclass(frozen=True, slots=True)
class CreatePaymentCommand:
    """Input for creating a payment.

    ``api_key_hash`` is the client scope. The raw API key never enters this layer.
    """

    api_key_hash: str
    idempotency_key: str
    amount: Decimal
    currency: Currency
    description: str | None
    metadata: JsonObject
    webhook_url: str | None
