import hashlib
import hmac

_UNSAFE_METHODS = frozenset({"POST", "PUT", "PATCH", "DELETE"})
_SAME_SITE_VALUES = frozenset({"same-origin", "none"})


def hash_api_key(api_key: str, *, pepper: str) -> str:
    """Return a hex SHA-256 of the API key mixed with the server pepper.

    The stored value is a hash. The raw key is never written to the database
    or to logs by this function.
    """
    if api_key == "":
        raise ValueError("api key must not be empty")
    if pepper == "":
        raise ValueError("pepper must not be empty")
    material = f"{pepper}:{api_key}".encode()
    return hashlib.sha256(material).hexdigest()


def api_key_matches(provided: str, stored_hash: str, *, pepper: str) -> bool:
    """Compare a presented API key with a stored hash in constant time."""
    try:
        actual = hash_api_key(provided, pepper=pepper)
    except ValueError:
        return False
    if len(actual) != len(stored_hash):
        return False
    return hmac.compare_digest(actual, stored_hash)


def is_cross_site_write(method: str, sec_fetch_site: str | None) -> bool:
    """Reject browser state changes that declare a foreign fetch site.

    A missing ``Sec-Fetch-Site`` header is allowed: non-browser clients do not
    send it. ``same-origin`` and ``none`` are allowed.
    """
    if method.upper() not in _UNSAFE_METHODS:
        return False
    if sec_fetch_site is None or sec_fetch_site == "":
        return False
    return sec_fetch_site.lower() not in _SAME_SITE_VALUES
