from typing import Any

from httpx import ASGITransport, AsyncClient
from pydantic import BaseModel
from starlette.requests import Request

from app.api.v1.dependencies.services import get_readiness_service
from app.api.v1.dependencies.settings import get_app_settings
from app.application.services.readiness import ReadinessService
from app.core.config import Settings
from app.domain.exceptions.base import DomainError
from app.main import create_app


class _OkProbe:
    async def ping(self) -> None:
        return None


async def test_live_returns_request_id(client: AsyncClient) -> None:
    response = await client.get("/health/live", headers={"X-Request-Id": "req_test_1"})
    assert response.status_code == 200
    assert response.json() == {"status": "live"}
    assert response.headers["x-request-id"] == "req_test_1"
    assert response.headers["cache-control"] == "no-store"


async def test_malicious_request_id_is_replaced(client: AsyncClient) -> None:
    response = await client.get("/health/live", headers={"X-Request-Id": "bad\nid"})
    assert response.status_code == 200
    assert response.headers["x-request-id"] != "bad\nid"
    assert "\n" not in response.headers["x-request-id"]


async def test_ready_reports_database_down_without_leaking_dsn(client: AsyncClient) -> None:
    response = await client.get("/health/ready")
    assert response.status_code == 503
    body = response.json()
    assert body["status"] == "not_ready"
    assert body["checks"]["database"] == "unavailable"
    assert "postgresql" not in response.text
    assert "payments:payments" not in response.text


async def test_ready_returns_ok_when_probe_succeeds(settings: Settings) -> None:
    application = create_app(settings)

    def override() -> ReadinessService:
        return ReadinessService(_OkProbe())

    application.dependency_overrides[get_readiness_service] = override
    async with application.router.lifespan_context(application):
        transport = ASGITransport(app=application, raise_app_exceptions=False)
        async with AsyncClient(transport=transport, base_url="http://test") as http_client:
            response = await http_client.get("/health/ready")
    assert response.status_code == 200
    assert response.json() == {"status": "ready", "checks": {"database": "ok"}}


async def test_unknown_path_uses_error_envelope(client: AsyncClient) -> None:
    response = await client.get("/missing", headers={"X-Request-Id": "req_missing"})
    assert response.status_code == 404
    assert response.json()["error"]["code"] == "http_error"
    assert response.json()["error"]["request_id"] == "req_missing"


async def test_cross_site_write_is_rejected(client: AsyncClient) -> None:
    rejected = await client.post("/health/live", headers={"Sec-Fetch-Site": "cross-site"})
    assert rejected.status_code == 403
    assert rejected.json()["error"]["code"] == "cross_site_request_blocked"

    allowed = await client.get("/health/live", headers={"Sec-Fetch-Site": "cross-site"})
    assert allowed.status_code == 200

    missing_header = await client.post("/health/live")
    assert missing_header.status_code == 405


async def test_domain_and_unexpected_errors_use_the_envelope(settings: Settings) -> None:
    application = create_app(settings)

    @application.get("/_test/domain")
    async def domain_failure() -> None:
        raise DomainError("not allowed")

    @application.get("/_test/boom")
    async def unexpected() -> None:
        raise RuntimeError("postgresql+asyncpg://payments:super-secret@db:5432/payments")

    class Payload(BaseModel):
        amount: int

    @application.post("/_test/echo")
    async def echo(payload: Payload) -> dict[str, int]:
        return {"amount": payload.amount}

    async with application.router.lifespan_context(application):
        transport = ASGITransport(app=application, raise_app_exceptions=False)
        async with AsyncClient(transport=transport, base_url="http://test") as http_client:
            domain_response = await http_client.get("/_test/domain")
            failure = await http_client.get("/_test/boom")
            invalid = await http_client.post("/_test/echo", json={"amount": "secret-value"})

    assert domain_response.status_code == 400
    assert domain_response.json()["error"]["code"] == "domain_error"
    assert failure.status_code == 500
    assert failure.json()["error"]["code"] == "internal_error"
    assert "super-secret" not in failure.text
    assert invalid.status_code == 422
    assert invalid.json()["error"]["code"] == "validation_error"
    assert "secret-value" not in invalid.text


def test_settings_dependency_reads_container(settings: Settings) -> None:
    application = create_app(settings)
    scope: dict[str, Any] = {
        "type": "http",
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": "/",
        "raw_path": b"/",
        "query_string": b"",
        "headers": [],
        "client": ("127.0.0.1", 50000),
        "server": ("test", 80),
        "app": application,
    }
    resolved = get_app_settings(Request(scope))
    assert resolved is settings
