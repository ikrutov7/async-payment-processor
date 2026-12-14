from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Header, status
from starlette.responses import Response

from app.api.v1.dependencies.auth import AuthenticatedClient, require_api_key
from app.api.v1.dependencies.services import get_create_payment_service, get_payment_reader
from app.api.v1.schemas.errors import ErrorResponse
from app.api.v1.schemas.payments import CreatePaymentBody, PaymentAccepted, PaymentView
from app.application.services.create_payment import CreatePaymentService
from app.application.services.get_payment import GetPaymentService

router = APIRouter(prefix="/api/v1/payments", tags=["payments"])

_ERRORS = {
    status.HTTP_401_UNAUTHORIZED: {"model": ErrorResponse},
    status.HTTP_409_CONFLICT: {"model": ErrorResponse},
    status.HTTP_422_UNPROCESSABLE_CONTENT: {"model": ErrorResponse},
}


@router.post(
    "",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=PaymentAccepted,
    responses=_ERRORS,
)
async def create_payment(
    body: CreatePaymentBody,
    response: Response,
    idempotency_key: Annotated[
        str,
        Header(
            alias="Idempotency-Key",
            min_length=1,
            max_length=255,
            pattern=r"^[A-Za-z0-9_-]+$",
        ),
    ],
    client: AuthenticatedClient = Depends(require_api_key),
    service: CreatePaymentService = Depends(get_create_payment_service),
) -> PaymentAccepted:
    response.headers["Cache-Control"] = "no-store"
    payment = await service.execute(
        body.to_command(api_key_hash=client.api_key_hash, idempotency_key=idempotency_key)
    )
    return PaymentAccepted.from_payment(payment)


@router.get(
    "/{payment_id}",
    response_model=PaymentView,
    responses={
        status.HTTP_401_UNAUTHORIZED: {"model": ErrorResponse},
        status.HTTP_404_NOT_FOUND: {"model": ErrorResponse},
        status.HTTP_422_UNPROCESSABLE_CONTENT: {"model": ErrorResponse},
    },
)
async def get_payment(
    payment_id: UUID,
    response: Response,
    client: AuthenticatedClient = Depends(require_api_key),
    service: GetPaymentService = Depends(get_payment_reader),
) -> PaymentView:
    response.headers["Cache-Control"] = "no-store"
    payment = await service.execute(payment_id, api_key_hash=client.api_key_hash)
    return PaymentView.from_payment(payment)
