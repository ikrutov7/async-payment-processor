import pytest

from app.core.logging import redact_secrets
from app.core.security import api_key_matches, hash_api_key, is_cross_site_write


def test_api_key_hash_is_stable_and_peppered() -> None:
    digest = hash_api_key("sk_live_123", pepper="pepper")
    assert digest == hash_api_key("sk_live_123", pepper="pepper")
    assert digest != hash_api_key("sk_live_123", pepper="other")
    assert "sk_live_123" not in digest
    assert api_key_matches("sk_live_123", digest, pepper="pepper")
    assert not api_key_matches("wrong", digest, pepper="pepper")
    assert not api_key_matches("sk_live_123", "abc", pepper="pepper")


def test_empty_api_key_is_rejected() -> None:
    with pytest.raises(ValueError):
        hash_api_key("", pepper="pepper")


@pytest.mark.parametrize(
    ("method", "site", "blocked"),
    [
        ("POST", "cross-site", True),
        ("PUT", "same-site", True),
        ("PATCH", "cross-site", True),
        ("DELETE", "CROSS-SITE", True),
        ("POST", "same-origin", False),
        ("POST", "none", False),
        ("POST", None, False),
        ("POST", "", False),
        ("GET", "cross-site", False),
    ],
)
def test_cross_site_write_policy(method: str, site: str | None, blocked: bool) -> None:
    assert is_cross_site_write(method, site) is blocked


def test_redact_secrets_removes_url_userinfo() -> None:
    raw = "connect postgresql+asyncpg://payments:super-secret@db:5432/payments failed"
    cleaned = redact_secrets(raw)
    assert "super-secret" not in cleaned
    assert "db:5432/payments" in cleaned
    assert "amqp://***@" in redact_secrets("dial amqp://user:pw@rabbit:5672/vhost")
