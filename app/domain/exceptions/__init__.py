"""Domain exceptions."""

from app.domain.exceptions.base import DomainError
from app.domain.exceptions.payment import (
    GatewayUnavailable,
    IdempotencyConflict,
    InvalidPaymentTransition,
    PaymentNotFound,
    WebhookUrlMissing,
)

__all__ = [
    "DomainError",
    "GatewayUnavailable",
    "IdempotencyConflict",
    "InvalidPaymentTransition",
    "PaymentNotFound",
    "WebhookUrlMissing",
]
