"""HTTP schemas for API v1."""

from app.api.v1.schemas.errors import ErrorDetail, ErrorResponse
from app.api.v1.schemas.health import HealthLiveResponse, HealthReadyResponse

__all__ = [
    "ErrorDetail",
    "ErrorResponse",
    "HealthLiveResponse",
    "HealthReadyResponse",
]
