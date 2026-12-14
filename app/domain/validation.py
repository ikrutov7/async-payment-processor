import json
import re
from datetime import datetime
from decimal import Decimal
from typing import Any

_SHA256_HEX = re.compile(r"^[0-9a-f]{64}$")
_IDEMPOTENCY_KEY = re.compile(r"^[A-Za-z0-9_-]{1,255}$")
_HTTP_URL = re.compile(r"^https?://\S+$")
_EVENT_TYPE = re.compile(r"^[a-z][a-z0-9_]*(?:\.[a-z][a-z0-9_]*){0,8}$")
_MONEY_QUANTUM = Decimal("0.01")
_MAX_AMOUNT = Decimal("9999999999999999.99")
_MAX_ERROR_LENGTH = 2000

JsonObject = dict[str, Any]


def require_aware(value: datetime, *, field: str) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{field} must be timezone-aware")
    return value


def require_sha256(value: str, *, field: str) -> str:
    if not isinstance(value, str) or _SHA256_HEX.fullmatch(value) is None:
        raise ValueError(f"{field} must be a 64-character lowercase sha256 hex digest")
    return value


def require_idempotency_key(value: str) -> str:
    if not isinstance(value, str) or _IDEMPOTENCY_KEY.fullmatch(value) is None:
        raise ValueError("idempotency_key must match ^[A-Za-z0-9_-]{1,255}$")
    return value


def require_http_url(value: str, *, field: str) -> str:
    if not isinstance(value, str) or len(value) > 2048 or _HTTP_URL.fullmatch(value) is None:
        raise ValueError(f"{field} must be an http(s) URL without spaces, at most 2048 characters")
    return value


def require_event_type(value: str) -> str:
    if not isinstance(value, str) or _EVENT_TYPE.fullmatch(value) is None:
        raise ValueError("event_type must be dot-separated lowercase tokens")
    return value


def require_money(amount: Decimal) -> Decimal:
    if isinstance(amount, float) or not isinstance(amount, Decimal):
        raise TypeError("amount must be Decimal")
    if not amount.is_finite():
        raise ValueError("amount must be finite")
    if amount <= 0 or amount > _MAX_AMOUNT:
        raise ValueError("amount must be greater than 0 and fit NUMERIC(18, 2)")
    quantized = amount.quantize(_MONEY_QUANTUM)
    if amount != quantized:
        raise ValueError("amount must have at most 2 decimal places")
    return quantized


def require_json_object(value: object, *, field: str) -> JsonObject:
    if not isinstance(value, dict):
        raise TypeError(f"{field} must be a JSON object")
    try:
        json.dumps(value)
    except TypeError as exc:
        raise ValueError(f"{field} must contain only JSON values") from exc
    return value


def require_optional_error(value: str | None, *, field: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise TypeError(f"{field} must be a string or null")
    if len(value) > _MAX_ERROR_LENGTH:
        raise ValueError(f"{field} must be at most {_MAX_ERROR_LENGTH} characters")
    return value


def require_attempts(value: int) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or value < 0 or value > 100:
        raise ValueError("attempts must be an integer from 0 to 100")
    return value
