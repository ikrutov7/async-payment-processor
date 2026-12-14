import pytest
from pydantic import SecretStr, ValidationError

from app.core.config import Settings, get_settings, reset_settings_cache
from tests.conftest import make_settings


def test_settings_repr_hides_secrets() -> None:
    settings = make_settings()
    rendered = repr(settings)
    assert "postgresql+asyncpg://" not in rendered
    assert "test-pepper" not in rendered
    assert "test-client-key" not in rendered
    assert "test-gateway-token" not in rendered
    assert "dev-webhook-secret" not in rendered
    assert "environment" in rendered


def test_database_url_must_be_async() -> None:
    with pytest.raises(ValidationError):
        make_settings(database_url="postgresql://payments:payments@127.0.0.1:5432/payments")


def test_get_settings_is_cached(monkeypatch: pytest.MonkeyPatch) -> None:
    reset_settings_cache()
    monkeypatch.setenv("ENVIRONMENT", "test")
    monkeypatch.setenv("API_KEY_PEPPER", "test-pepper")
    monkeypatch.setenv("LOG_LEVEL", "ERROR")
    first = get_settings()
    second = get_settings()
    assert first is second


def test_production_rejects_default_pepper() -> None:
    with pytest.raises(ValidationError):
        Settings(
            environment="production",
            api_key_pepper=SecretStr("dev-only-change-me"),
            database_url="postgresql+asyncpg://payments:prod-secret@db:5432/payments",
            rabbitmq_url="amqp://payments:prod-secret@rabbit:5672/",
            api_keys=[SecretStr("prod-client-key")],
            gateway_token=SecretStr("gateway-prod-token"),
            _env_file=None,
        )


def test_production_accepts_explicit_secrets() -> None:
    settings = Settings(
        environment="production",
        api_key_pepper=SecretStr("p" * 32),
        api_keys=[SecretStr("prod-client-key")],
        database_url="postgresql+asyncpg://payments:prod-secret@db:5432/payments",
        rabbitmq_url="amqp://payments:prod-secret@rabbit:5672/",
        gateway_base_url="https://gateway.internal",
        gateway_token=SecretStr("gateway-prod-token"),
        webhook_signing_secret=SecretStr("w" * 32),
        _env_file=None,
    )
    assert settings.environment == "production"
    assert settings.gateway_base_url == "https://gateway.internal"
    assert len(settings.trusted_api_key_hashes()) == 1
    assert "prod-client-key" not in repr(settings)


def test_production_rejects_guest_broker() -> None:
    with pytest.raises(ValidationError):
        Settings(
            environment="production",
            api_key_pepper=SecretStr("p" * 32),
            api_keys=[SecretStr("prod-client-key")],
            database_url="postgresql+asyncpg://payments:prod-secret@db:5432/payments",
            rabbitmq_url="amqp://guest:guest@rabbit:5672/",
            gateway_token=SecretStr("gateway-prod-token"),
            _env_file=None,
        )


def test_production_rejects_the_local_webhook_secret() -> None:
    with pytest.raises(ValidationError):
        Settings(
            environment="production",
            api_key_pepper=SecretStr("p" * 32),
            api_keys=[SecretStr("prod-client-key")],
            database_url="postgresql+asyncpg://payments:prod-secret@db:5432/payments",
            rabbitmq_url="amqp://payments:prod-secret@rabbit:5672/",
            gateway_token=SecretStr("gateway-prod-token"),
            webhook_signing_secret=SecretStr("dev-webhook-secret"),
            _env_file=None,
        )


def test_production_rejects_the_local_api_key() -> None:
    with pytest.raises(ValidationError):
        Settings(
            environment="production",
            api_key_pepper=SecretStr("p" * 32),
            api_keys=[SecretStr("dev-api-key")],
            database_url="postgresql+asyncpg://payments:prod-secret@db:5432/payments",
            rabbitmq_url="amqp://payments:prod-secret@rabbit:5672/",
            gateway_token=SecretStr("gateway-prod-token"),
            _env_file=None,
        )
