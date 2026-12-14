from typing import Any

import structlog
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette import status
from starlette.exceptions import HTTPException

from app.api.v1.schemas.errors import ErrorDetail, ErrorResponse
from app.core.logging import redact_secrets
from app.domain.exceptions.base import DomainError

_STATUS_BY_CODE: dict[str, int] = {
    "payment_not_found": status.HTTP_404_NOT_FOUND,
    "idempotency_conflict": status.HTTP_409_CONFLICT,
    "invalid_payment_transition": status.HTTP_409_CONFLICT,
    "gateway_unavailable": status.HTTP_503_SERVICE_UNAVAILABLE,
    "webhook_url_missing": status.HTTP_422_UNPROCESSABLE_CONTENT,
}


def http_status_for(error: DomainError) -> int:
    """Map a domain code to an HTTP status. Unknown codes are a client error."""
    return _STATUS_BY_CODE.get(error.code, status.HTTP_400_BAD_REQUEST)


def error_response(
    *,
    status_code: int,
    code: str,
    message: str,
    request_id: str | None,
    details: list[dict[str, Any]] | None = None,
    headers: dict[str, str] | None = None,
) -> JSONResponse:
    response = JSONResponse(
        status_code=status_code,
        content=error_payload(
            code=code,
            message=message,
            request_id=request_id,
            details=details,
        ),
        headers=headers,
    )
    if request_id is not None:
        response.headers["X-Request-Id"] = request_id
    return response


def error_payload(
    *,
    code: str,
    message: str,
    request_id: str | None,
    details: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    body = ErrorResponse(
        error=ErrorDetail(
            code=code,
            message=message,
            request_id=request_id,
            details=details,
        )
    )
    return body.model_dump(exclude_none=True)


def request_id_from(request: Request) -> str | None:
    value = getattr(request.state, "request_id", None)
    if isinstance(value, str):
        return value
    return None


def _validation_details(exc: RequestValidationError) -> list[dict[str, Any]]:
    details: list[dict[str, Any]] = []
    for item in exc.errors():
        location = item.get("loc", ())
        details.append(
            {
                "type": item.get("type"),
                "loc": list(location) if isinstance(location, tuple) else location,
                "msg": item.get("msg"),
            }
        )
    return details


class AuthenticationError(Exception):
    """Presented API key is missing or unknown."""

    code = "unauthorized"

    def __init__(self, message: str) -> None:
        self.message = message
        super().__init__(message)


def register_exception_handlers(app: FastAPI) -> None:
    @app.exception_handler(AuthenticationError)
    async def handle_authentication_error(
        request: Request,
        exc: AuthenticationError,
    ) -> JSONResponse:
        return error_response(
            status_code=status.HTTP_401_UNAUTHORIZED,
            code=exc.code,
            message=exc.message,
            request_id=request_id_from(request),
            headers={"WWW-Authenticate": "ApiKey"},
        )

    @app.exception_handler(DomainError)
    async def handle_domain_error(request: Request, exc: DomainError) -> JSONResponse:
        return error_response(
            status_code=http_status_for(exc),
            code=exc.code,
            message=exc.message,
            request_id=request_id_from(request),
        )

    @app.exception_handler(HTTPException)
    async def handle_http_exception(request: Request, exc: HTTPException) -> JSONResponse:
        message = exc.detail if isinstance(exc.detail, str) else "Request failed."
        return error_response(
            status_code=exc.status_code,
            code="http_error",
            message=message,
            request_id=request_id_from(request),
            headers=dict(exc.headers) if exc.headers else None,
        )

    @app.exception_handler(RequestValidationError)
    async def handle_validation_error(
        request: Request,
        exc: RequestValidationError,
    ) -> JSONResponse:
        return error_response(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            code="validation_error",
            message="Request validation failed.",
            request_id=request_id_from(request),
            details=_validation_details(exc),
        )

    @app.exception_handler(Exception)
    async def handle_unexpected_error(request: Request, exc: Exception) -> JSONResponse:
        structlog.get_logger("app.http").error(
            "unhandled_exception",
            error_type=type(exc).__name__,
            error=redact_secrets(str(exc)),
        )
        return error_response(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            code="internal_error",
            message="Internal server error.",
            request_id=request_id_from(request),
        )
