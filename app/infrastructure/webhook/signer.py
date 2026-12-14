import hashlib
import hmac


def sign_webhook(*, secret: str, timestamp: int, webhook_id: str, body: bytes) -> str:
    """Return ``v1=<hex>`` HMAC-SHA256 over ``{timestamp}.{webhook_id}.{body}``.

    The signed bytes are the stored snapshot. Delivery retries sign the same
    body. This function does not send HTTP.
    """
    if secret == "":
        raise ValueError("webhook secret must not be empty")
    if webhook_id == "":
        raise ValueError("webhook id must not be empty")
    message = f"{timestamp}.{webhook_id}.".encode() + body
    digest = hmac.new(secret.encode("utf-8"), message, hashlib.sha256).hexdigest()
    return f"v1={digest}"
