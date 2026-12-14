from app.domain.exceptions.base import DomainError


class PaymentNotFound(DomainError):
    code = "payment_not_found"


class IdempotencyConflict(DomainError):
    code = "idempotency_conflict"


class InvalidPaymentTransition(DomainError):
    code = "invalid_payment_transition"


class GatewayUnavailable(DomainError):
    code = "gateway_unavailable"


class WebhookUrlMissing(DomainError):
    code = "webhook_url_missing"
