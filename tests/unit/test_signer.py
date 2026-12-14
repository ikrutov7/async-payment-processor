import pytest

from app.infrastructure.webhook.signer import sign_webhook


def test_sign_webhook_matches_known_vector() -> None:
    signature = sign_webhook(
        secret="test-secret",
        timestamp=1700000000,
        webhook_id="wh_123",
        body=b'{"status":"succeeded"}',
    )
    assert signature == "v1=8fe9ceea1a12461c32bfa4bc8cb406d47c8aacfda2704f733b5fd123a47da4ce"


def test_sign_webhook_changes_when_body_changes() -> None:
    first = sign_webhook(secret="test-secret", timestamp=1, webhook_id="wh", body=b"a")
    second = sign_webhook(secret="test-secret", timestamp=1, webhook_id="wh", body=b"b")
    assert first != second


def test_sign_webhook_rejects_empty_secret() -> None:
    with pytest.raises(ValueError):
        sign_webhook(secret="", timestamp=1, webhook_id="wh", body=b"{}")
