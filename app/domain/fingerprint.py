import hashlib
import json
from decimal import Decimal

from app.domain.enums.statuses import Currency
from app.domain.validation import JsonObject, require_http_url, require_json_object, require_money


def payment_request_hash(
    *,
    amount: Decimal,
    currency: Currency,
    description: str | None,
    metadata: JsonObject,
    webhook_url: str | None,
) -> str:
    """Fingerprint of the create-payment body.

    The idempotency key is the lookup scope together with the API key hash.
    It is not part of this digest. The same body produces the same digest.
    """
    if not isinstance(currency, Currency):
        raise TypeError("currency must be a Currency")
    normalized_amount = require_money(amount)
    normalized_metadata = require_json_object(metadata, field="metadata")
    normalized_url = (
        None if webhook_url is None else require_http_url(webhook_url, field="webhook_url")
    )
    canonical = json.dumps(
        {
            "amount": format(normalized_amount, "f"),
            "currency": currency.value,
            "description": description,
            "metadata": normalized_metadata,
            "webhook_url": normalized_url,
        },
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode()).hexdigest()
