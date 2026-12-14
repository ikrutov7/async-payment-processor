from app.domain.enums.statuses import PaymentStatus
from app.domain.exceptions.payment import InvalidPaymentTransition

_ALLOWED: dict[PaymentStatus, frozenset[PaymentStatus]] = {
    PaymentStatus.PENDING: frozenset({PaymentStatus.SUCCEEDED, PaymentStatus.FAILED}),
}


def ensure_transition(current: PaymentStatus, target: PaymentStatus) -> None:
    """Allow ``pending → succeeded`` and ``pending → failed``.

    A terminal status has no outgoing transition.
    """
    if target not in _ALLOWED.get(current, frozenset()):
        raise InvalidPaymentTransition(
            f"payment cannot move from {current.value} to {target.value}"
        )
