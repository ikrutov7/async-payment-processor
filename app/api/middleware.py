import re
import time
from uuid import uuid4

import structlog
from starlette.datastructures import MutableHeaders
from starlette.requests import Request
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.api.errors import error_response
from app.core.logging import bind_request_context, clear_request_context
from app.core.security import is_cross_site_write

_REQUEST_ID = re.compile(r"[A-Za-z0-9_-]{1,128}")


def _request_id(header: str | None) -> str:
    if header is not None and _REQUEST_ID.fullmatch(header):
        return header
    return str(uuid4())


class RequestContextMiddleware:
    """Bind a request id, emit one access log, and return the id in a header."""

    def __init__(self, app: ASGIApp) -> None:
        self._app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return

        request = Request(scope, receive=receive)
        request_id = _request_id(request.headers.get("x-request-id"))
        request.state.request_id = request_id
        bind_request_context(request_id=request_id)
        started = time.perf_counter()
        status_code = 500

        async def send_with_request_id(message: Message) -> None:
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = int(message["status"])
                headers = MutableHeaders(raw=list(message.get("headers", [])))
                headers["X-Request-Id"] = request_id
                message["headers"] = headers.raw
            await send(message)

        try:
            await self._app(scope, receive, send_with_request_id)
        finally:
            duration_ms = round((time.perf_counter() - started) * 1000, 2)
            log = structlog.get_logger("app.http")
            fields = {
                "http_method": request.method,
                "path": request.url.path,
                "status_code": status_code,
                "duration_ms": duration_ms,
            }
            if request.url.path.startswith("/health/"):
                log.debug("request_completed", **fields)
            else:
                log.info("request_completed", **fields)
            clear_request_context()


class CrossSiteWriteMiddleware:
    """Block state-changing requests that declare a foreign ``Sec-Fetch-Site``."""

    def __init__(self, app: ASGIApp) -> None:
        self._app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return

        request = Request(scope)
        if is_cross_site_write(request.method, request.headers.get("sec-fetch-site")):
            request_id = getattr(request.state, "request_id", None)
            response = error_response(
                status_code=403,
                code="cross_site_request_blocked",
                message="State-changing requests from another site are rejected.",
                request_id=request_id if isinstance(request_id, str) else None,
            )
            await response(scope, receive, send)
            return

        await self._app(scope, receive, send)
