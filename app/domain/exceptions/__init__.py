"""Domain exceptions."""

from app.domain.exceptions.base import DomainError
from app.domain.exceptions.payment import (
    GatewayUnavailable,
    IdempotencyConflict,
    InvalidPaymentTransition,
    PaymentNotFound,
    WebhookUrlMissing,
)
from app.domain.exceptions.processed_event import DuplicateProcessedEvent

__all__ = [
    "DomainError",
    "DuplicateProcessedEvent",
    "GatewayUnavailable",
    "IdempotencyConflict",
    "InvalidPaymentTransition",
    "PaymentNotFound",
    "WebhookUrlMissing",
]
