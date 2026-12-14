import hmac
from dataclasses import dataclass

from fastapi import Depends
from fastapi.security import APIKeyHeader

from app.api.errors import AuthenticationError
from app.api.v1.dependencies.settings import get_app_settings
from app.core.config import Settings
from app.core.security import hash_api_key

_api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)


@dataclass(frozen=True, slots=True)
class AuthenticatedClient:
    """Caller identified by the hash of the presented API key."""

    api_key_hash: str


async def require_api_key(
    presented: str | None = Depends(_api_key_header),
    settings: Settings = Depends(get_app_settings),
) -> AuthenticatedClient:
    """Accept a configured ``X-API-Key``. The raw key is not stored or logged."""
    if presented is None or presented.strip() == "":
        raise AuthenticationError("API key is required.")
    pepper = settings.api_key_pepper.get_secret_value()
    try:
        actual = hash_api_key(presented, pepper=pepper)
    except ValueError:
        raise AuthenticationError("API key is unknown.") from None
    matched: str | None = None
    for known in settings.trusted_api_key_hashes():
        if hmac.compare_digest(actual, known):
            matched = known
    if matched is None:
        raise AuthenticationError("API key is unknown.")
    return AuthenticatedClient(api_key_hash=matched)
