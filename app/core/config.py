from collections.abc import Iterable
from functools import lru_cache
from typing import Literal

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from app.core.security import hash_api_key

_DEV_PEPPER = "dev-only-change-me"
_DEV_API_KEY = "dev-api-key"
_DEV_DB_PASSWORD_MARKER = ":payments@"
_DEV_RABBIT_CREDENTIALS = "guest:guest@"
_DEV_WEBHOOK_SECRET = "dev-webhook-secret"


class Settings(BaseSettings):
    """Environment-backed settings.

    Secrets stay on the object and are omitted from ``repr``. Callers pass
    primitive values into infrastructure adapters instead of logging settings.
    """

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    environment: Literal["local", "test", "production"] = "local"
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"
    log_json: bool | None = None

    host: str = "127.0.0.1"
    port: int = Field(default=8077, ge=1, le=65535)

    database_url: str = "postgresql+asyncpg://payments:payments@127.0.0.1:5432/payments"
    db_pool_size: int = Field(default=10, ge=1, le=50)
    db_max_overflow: int = Field(default=20, ge=0, le=100)
    db_connect_timeout_seconds: float = Field(default=5, gt=0, le=30)

    rabbitmq_url: str = "amqp://payments:payments@127.0.0.1:5672/"
    rabbitmq_prefetch_count: int = Field(default=16, ge=1, le=1000)
    rabbitmq_max_attempts: int = Field(default=3, ge=1, le=3)
    rabbitmq_retry_base_seconds: float = Field(default=5, gt=0, le=300)
    rabbitmq_retry_cap_seconds: float = Field(default=300, gt=0, le=300)
    rabbitmq_reconnect_interval_seconds: float = Field(default=5.0, gt=0, le=60)
    rabbitmq_publish_timeout_seconds: float = Field(default=5.0, gt=0, le=30)
    outbox_batch_size: int = Field(default=50, ge=1, le=100)
    outbox_lease_seconds: float = Field(default=30, gt=0, le=120)
    outbox_poll_interval_seconds: float = Field(default=1, gt=0, le=60)
    outbox_backoff_base_seconds: float = Field(default=1, gt=0, le=60)
    outbox_backoff_cap_seconds: float = Field(default=300, gt=0, le=3600)

    api_key_pepper: SecretStr = SecretStr(_DEV_PEPPER)
    api_keys: list[SecretStr] = Field(default_factory=list)

    gateway_base_url: str = "http://127.0.0.1:8090"
    gateway_token: SecretStr = SecretStr("")
    gateway_timeout_seconds: float = Field(default=10, gt=0, le=60)

    webhook_batch_size: int = Field(default=50, ge=1, le=100)
    webhook_lease_seconds: float = Field(default=30, gt=0, le=120)
    webhook_poll_interval_seconds: float = Field(default=1, gt=0, le=60)
    webhook_max_attempts: int = Field(default=3, ge=1, le=3)
    webhook_backoff_base_seconds: float = Field(default=1, gt=0, le=60)
    webhook_backoff_cap_seconds: float = Field(default=300, gt=0, le=3600)
    webhook_connect_timeout_seconds: float = Field(default=3, gt=0, le=30)
    webhook_read_timeout_seconds: float = Field(default=10, gt=0, le=60)
    webhook_signing_secret: SecretStr = SecretStr(_DEV_WEBHOOK_SECRET)

    @field_validator("log_level", mode="before")
    @classmethod
    def normalize_log_level(cls, value: object) -> object:
        if isinstance(value, str):
            return value.upper()
        return value

    @field_validator("database_url")
    @classmethod
    def database_url_uses_async_driver(cls, value: str) -> str:
        if not value.startswith("postgresql+asyncpg://"):
            raise ValueError("DATABASE_URL must use the postgresql+asyncpg driver")
        return value

    @field_validator("rabbitmq_url")
    @classmethod
    def rabbitmq_url_has_amqp_scheme(cls, value: str) -> str:
        if not value.startswith(("amqp://", "amqps://")):
            raise ValueError("RABBITMQ_URL must start with amqp:// or amqps://")
        return value

    @field_validator("gateway_base_url")
    @classmethod
    def gateway_url_is_http(cls, value: str) -> str:
        if not value.startswith(("http://", "https://")):
            raise ValueError("GATEWAY_BASE_URL must start with http:// or https://")
        return value.rstrip("/")

    @field_validator("api_key_pepper")
    @classmethod
    def pepper_is_present(cls, value: SecretStr) -> SecretStr:
        if value.get_secret_value() == "":
            raise ValueError("API_KEY_PEPPER must not be empty")
        return value

    @field_validator("api_keys", mode="before")
    @classmethod
    def parse_api_keys(cls, value: object) -> object:
        if value is None or value == "":
            return []
        if isinstance(value, str):
            parts = [part.strip() for part in value.split(",")]
            if any(part == "" for part in parts):
                raise ValueError("API_KEYS entries must not be empty")
            return parts
        return value

    @field_validator("webhook_signing_secret")
    @classmethod
    def webhook_secret_is_present(cls, value: SecretStr) -> SecretStr:
        if value.get_secret_value() == "":
            raise ValueError("WEBHOOK_SIGNING_SECRET must not be empty")
        return value

    @model_validator(mode="after")
    def backoff_cap_covers_the_base(self) -> "Settings":
        if self.outbox_backoff_cap_seconds < self.outbox_backoff_base_seconds:
            raise ValueError(
                "OUTBOX_BACKOFF_CAP_SECONDS must be at least OUTBOX_BACKOFF_BASE_SECONDS"
            )
        if self.webhook_backoff_cap_seconds < self.webhook_backoff_base_seconds:
            raise ValueError(
                "WEBHOOK_BACKOFF_CAP_SECONDS must be at least WEBHOOK_BACKOFF_BASE_SECONDS"
            )
        if self.rabbitmq_retry_cap_seconds < self.rabbitmq_retry_base_seconds:
            raise ValueError(
                "RABBITMQ_RETRY_CAP_SECONDS must be at least RABBITMQ_RETRY_BASE_SECONDS"
            )
        return self

    @model_validator(mode="after")
    def production_secrets_are_explicit(self) -> "Settings":
        if self.environment != "production":
            return self
        pepper = self.api_key_pepper.get_secret_value()
        if pepper == _DEV_PEPPER or len(pepper) < 32:
            raise ValueError(
                "API_KEY_PEPPER must be a non-default value of at least 32 characters "
                "when ENVIRONMENT=production"
            )
        if _DEV_DB_PASSWORD_MARKER in self.database_url:
            raise ValueError(
                "DATABASE_URL must not use the local development password when "
                "ENVIRONMENT=production"
            )
        if _DEV_RABBIT_CREDENTIALS in self.rabbitmq_url:
            raise ValueError("RABBITMQ_URL must not use guest:guest when ENVIRONMENT=production")
        if self.gateway_token.get_secret_value() == "":
            raise ValueError("GATEWAY_TOKEN is required when ENVIRONMENT=production")
        raw_keys = [item.get_secret_value() for item in self.api_keys]
        if not raw_keys or _DEV_API_KEY in raw_keys:
            raise ValueError(
                "API_KEYS must list at least one non-default key when ENVIRONMENT=production"
            )
        webhook_secret = self.webhook_signing_secret.get_secret_value()
        if webhook_secret == _DEV_WEBHOOK_SECRET or len(webhook_secret) < 32:
            raise ValueError(
                "WEBHOOK_SIGNING_SECRET must be a non-default value of at least 32 characters "
                "when ENVIRONMENT=production"
            )
        return self

    def trusted_api_key_hashes(self) -> tuple[str, ...]:
        """Hashes of the configured API keys. The raw keys are not retained here."""
        pepper = self.api_key_pepper.get_secret_value()
        hashes: list[str] = []
        for item in self.api_keys:
            digest = hash_api_key(item.get_secret_value(), pepper=pepper)
            if digest not in hashes:
                hashes.append(digest)
        return tuple(hashes)

    def __repr_args__(self) -> Iterable[tuple[str, object]]:
        return (("environment", self.environment), ("log_level", self.log_level))


@lru_cache(maxsize=1)
def _cached_settings() -> Settings:
    return Settings()


def get_settings() -> Settings:
    """Return the process settings, loaded once."""
    return _cached_settings()


def reset_settings_cache() -> None:
    """Drop the cached settings. Tests use this after changing the environment."""
    _cached_settings.cache_clear()
