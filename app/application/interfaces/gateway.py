from enum import StrEnum
from typing import Protocol

from app.domain.entities.payment import Payment


class GatewayOutcome(StrEnum):
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    UNAVAILABLE = "unavailable"


class GatewayCharge:
    """Result of one charge attempt. ``UNAVAILABLE`` leaves the payment pending."""

    def __init__(self, outcome: GatewayOutcome, failure_reason: str | None = None) -> None:
        self.outcome = outcome
        self.failure_reason = failure_reason


class PaymentGateway(Protocol):
    async def charge(self, payment: Payment) -> GatewayCharge:
        """Charge the gateway. The caller must not hold a database transaction."""
