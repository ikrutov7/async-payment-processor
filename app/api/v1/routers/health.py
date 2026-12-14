from fastapi import APIRouter, Depends, status
from fastapi.responses import JSONResponse
from starlette.responses import Response

from app.api.v1.dependencies.services import get_readiness_service
from app.api.v1.schemas.health import HealthLiveResponse, HealthReadyResponse
from app.application.services.readiness import ReadinessService

router = APIRouter(tags=["health"])


@router.get("/health/live", response_model=HealthLiveResponse, status_code=status.HTTP_200_OK)
async def health_live(response: Response) -> HealthLiveResponse:
    response.headers["Cache-Control"] = "no-store"
    return HealthLiveResponse(status="live")


@router.get(
    "/health/ready",
    response_model=HealthReadyResponse,
    responses={
        status.HTTP_200_OK: {"model": HealthReadyResponse},
        status.HTTP_503_SERVICE_UNAVAILABLE: {"model": HealthReadyResponse},
    },
)
async def health_ready(
    service: ReadinessService = Depends(get_readiness_service),
) -> JSONResponse:
    report = await service.check()
    body = HealthReadyResponse.from_readiness(report)
    status_code = status.HTTP_200_OK if report.ready else status.HTTP_503_SERVICE_UNAVAILABLE
    return JSONResponse(
        status_code=status_code,
        content=body.model_dump(),
        headers={"Cache-Control": "no-store"},
    )
