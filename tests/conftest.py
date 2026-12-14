import os

os.environ.setdefault("ENVIRONMENT", "test")
os.environ.setdefault("API_KEY_PEPPER", "test-pepper")

from collections.abc import AsyncIterator

import pytest
from httpx import ASGITransport, AsyncClient
from pydantic import SecretStr

from app.core.config import Settings, reset_settings_cache
from app.main import create_app


def make_settings(**overrides: object) -> Settings:
    values: dict[str, object] = {
        "environment": "test",
        "log_level": "ERROR",
        "api_key_pepper": SecretStr("test-pepper"),
        "api_keys": [SecretStr("test-client-key"), SecretStr("other-client-key")],
        "database_url": "postgresql+asyncpg://payments:payments@127.0.0.1:1/payments",
        "db_connect_timeout_seconds": 1,
        "rabbitmq_url": "amqp://payments:payments@127.0.0.1:1/",
        "gateway_base_url": "http://127.0.0.1:8090",
        "gateway_token": SecretStr("test-gateway-token"),
        "log_json": False,
    }
    values.update(overrides)
    return Settings(**values, _env_file=None)  # type: ignore[arg-type]


@pytest.fixture(autouse=True)
def _clear_settings_cache() -> AsyncIterator[None]:
    reset_settings_cache()
    yield
    reset_settings_cache()


@pytest.fixture
def settings() -> Settings:
    return make_settings()


@pytest.fixture
async def client(settings: Settings) -> AsyncIterator[AsyncClient]:
    application = create_app(settings)
    async with application.router.lifespan_context(application):
        transport = ASGITransport(app=application, raise_app_exceptions=False)
        async with AsyncClient(transport=transport, base_url="http://test") as http_client:
            yield http_client
