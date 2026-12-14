"""In-process stand-in for the external payment gateway.

The consumer depends on the ``PaymentGateway`` port. This module does not
import FastStream or the consumer.
"""

import asyncio
import random
from collections.abc import Awaitable, Callable
from typing import Protocol

from app.application.interfaces.gateway import GatewayCharge, GatewayOutcome
from app.domain.entities.payment import Payment

_SUCCESS_PROBABILITY = 0.9
_MIN_DELAY_SECONDS = 2.0
_MAX_DELAY_SECONDS = 5.0
_DECLINED = "gateway declined the payment"


class RandomSource(Protocol):
    def random(self) -> float:
        """Return a float in the half-open interval ``[0.0, 1.0)``."""


class FakePaymentGateway:
    """Wait 2–5 seconds, then succeed with probability 0.9 and fail otherwise.

    ``rng`` and ``sleep`` are replaceable so tests do not wait on the wall clock.
    A failure here is a business decline, not an unavailable gateway.
    """

    def __init__(
        self,
        *,
        rng: RandomSource | None = None,
        sleep: Callable[[float], Awaitable[None]] | None = None,
    ) -> None:
        self._rng = rng if rng is not None else random.Random()
        self._sleep = sleep if sleep is not None else asyncio.sleep

    async def charge(self, payment: Payment) -> GatewayCharge:
        delay = _MIN_DELAY_SECONDS + self._rng.random() * (_MAX_DELAY_SECONDS - _MIN_DELAY_SECONDS)
        await self._sleep(delay)
        if self._rng.random() < _SUCCESS_PROBABILITY:
            return GatewayCharge(GatewayOutcome.SUCCEEDED)
        return GatewayCharge(GatewayOutcome.FAILED, failure_reason=_DECLINED)
