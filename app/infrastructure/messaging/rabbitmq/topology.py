"""RabbitMQ topology for payment events.

FastStream 0.7 declares these objects through aio-pika. Queues are quorum
queues: they are durable, and ``x-delivery-limit`` stops a crashed consumer
from redelivering the same message forever. Exchanges are direct because every
routing key is an exact string.

Retry is not ``basic.nack(requeue=true)``. The consumer acknowledges the
original message and publishes a new persistent one to the retry exchange with
a per-message TTL. When that TTL expires, the retry queue's dead-letter
exchange routes it back to ``payments.new``. The ``x-attempt`` header counts
those hops. At the cap, the consumer publishes to ``payments.dlq`` and
acknowledges. A queue has one dead-letter exchange, so the main queue's
dead-letter target is the DLQ, never the retry queue: a reject cannot bounce
between the two.
"""

from dataclasses import dataclass

from faststream.rabbit import ExchangeType, QueueType, RabbitExchange, RabbitQueue

PAYMENTS_EXCHANGE_NAME = "payments.exchange"
PAYMENTS_RETRY_EXCHANGE_NAME = "payments.retry.exchange"
PAYMENTS_DLX_NAME = "payments.dlx"

PAYMENTS_NEW_QUEUE_NAME = "payments.new"
PAYMENTS_RETRY_QUEUE_NAME = "payments.retry"
PAYMENTS_DLQ_NAME = "payments.dlq"

PAYMENT_CREATED = "payment.created"
PAYMENT_RETRY = "payment.retry"
PAYMENT_FAILED = "payment.failed"

# Broker-side cap on unacked redeliveries of one copy. Independent from the
# application attempt cap: each republish is a new message and starts again.
DELIVERY_LIMIT = 20

# Per-message TTL on the retry queue. The queue TTL is the same ceiling, so a
# message without an expiration still returns once instead of sitting forever.
RETRY_DELAYS_SECONDS = (5, 15, 60, 180, 300)
RETRY_QUEUE_TTL_MS = RETRY_DELAYS_SECONDS[-1] * 1000


def _direct_exchange(name: str) -> RabbitExchange:
    return RabbitExchange(
        name,
        type=ExchangeType.DIRECT,
        durable=True,
        auto_delete=False,
        robust=True,
    )


def _quorum_queue(
    name: str,
    routing_key: str,
    arguments: dict[str, str | int],
) -> RabbitQueue:
    return RabbitQueue(
        name,
        queue_type=QueueType.QUORUM,
        durable=True,
        exclusive=False,
        auto_delete=False,
        robust=True,
        routing_key=routing_key,
        arguments=arguments,
    )


PAYMENTS_EXCHANGE = _direct_exchange(PAYMENTS_EXCHANGE_NAME)
PAYMENTS_RETRY_EXCHANGE = _direct_exchange(PAYMENTS_RETRY_EXCHANGE_NAME)
PAYMENTS_DLX = _direct_exchange(PAYMENTS_DLX_NAME)

PAYMENTS_NEW = _quorum_queue(
    PAYMENTS_NEW_QUEUE_NAME,
    PAYMENT_CREATED,
    {
        "x-dead-letter-exchange": PAYMENTS_DLX_NAME,
        "x-dead-letter-routing-key": PAYMENT_FAILED,
        "x-dead-letter-strategy": "at-least-once",
        "x-delivery-limit": DELIVERY_LIMIT,
    },
)
PAYMENTS_RETRY = _quorum_queue(
    PAYMENTS_RETRY_QUEUE_NAME,
    PAYMENT_RETRY,
    {
        "x-dead-letter-exchange": PAYMENTS_EXCHANGE_NAME,
        "x-dead-letter-routing-key": PAYMENT_CREATED,
        "x-dead-letter-strategy": "at-least-once",
        "x-message-ttl": RETRY_QUEUE_TTL_MS,
        "x-delivery-limit": DELIVERY_LIMIT,
    },
)
PAYMENTS_DLQ = _quorum_queue(PAYMENTS_DLQ_NAME, PAYMENT_FAILED, {})

EXCHANGES = (PAYMENTS_EXCHANGE, PAYMENTS_RETRY_EXCHANGE, PAYMENTS_DLX)


@dataclass(frozen=True, slots=True)
class QueueBinding:
    queue: RabbitQueue
    exchange: RabbitExchange
    routing_key: str

    def __post_init__(self) -> None:
        if self.queue.routing() != self.routing_key:
            raise RuntimeError("queue routing key does not match the binding")


BINDINGS = (
    QueueBinding(PAYMENTS_NEW, PAYMENTS_EXCHANGE, PAYMENT_CREATED),
    QueueBinding(PAYMENTS_RETRY, PAYMENTS_RETRY_EXCHANGE, PAYMENT_RETRY),
    QueueBinding(PAYMENTS_DLQ, PAYMENTS_DLX, PAYMENT_FAILED),
)
