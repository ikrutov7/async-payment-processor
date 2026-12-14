"""Webhook worker process. The API process does not import this module.

The process polls ``webhook_deliveries``. It does not connect to RabbitMQ.
SIGINT and SIGTERM finish the current batch, then close the HTTP client and
the database pool.
"""

import asyncio
import os
import signal
from datetime import timedelta
from uuid import uuid4

import httpx
import structlog

from app.application.services.deliver_webhooks import WebhookDispatcher, WebhookWorker
from app.core.config import Settings, get_settings
from app.core.logging import configure_logging, redact_secrets
from app.infrastructure.clock import SystemClock
from app.infrastructure.database.session import create_database_engine, create_session_factory
from app.infrastructure.database.unit_of_work import SqlAlchemyUnitOfWork
from app.infrastructure.webhook.client import SystemResolver, WebhookHttpClient


def main() -> None:
    settings = get_settings()
    configure_logging(settings)
    try:
        asyncio.run(_run(settings))
    except Exception as exc:
        structlog.get_logger("app.webhook").error(
            "webhook_worker_failed",
            error_type=type(exc).__name__,
            error=redact_secrets(str(exc)),
        )
        raise SystemExit(1) from None


async def _run(settings: Settings) -> None:
    engine = create_database_engine(settings)
    session_factory = create_session_factory(engine)
    http = httpx.AsyncClient(
        timeout=httpx.Timeout(
            connect=settings.webhook_connect_timeout_seconds,
            read=settings.webhook_read_timeout_seconds,
            write=settings.webhook_read_timeout_seconds,
            pool=settings.webhook_connect_timeout_seconds,
        ),
        follow_redirects=False,
        trust_env=False,
        transport=httpx.AsyncHTTPTransport(retries=0),
    )
    client = WebhookHttpClient(
        http,
        SystemResolver(),
        SystemClock(),
        secret=settings.webhook_signing_secret.get_secret_value(),
    )
    dispatcher = WebhookDispatcher(
        lambda: SqlAlchemyUnitOfWork(session_factory),
        client,
        SystemClock(),
        batch_size=settings.webhook_batch_size,
        lease=timedelta(seconds=settings.webhook_lease_seconds),
        max_attempts=settings.webhook_max_attempts,
        backoff_base=timedelta(seconds=settings.webhook_backoff_base_seconds),
        backoff_cap=timedelta(seconds=settings.webhook_backoff_cap_seconds),
    )
    stop = asyncio.Event()
    _install_stop(stop)
    structlog.get_logger("app.webhook").info("webhook_worker_process", worker_id=_worker_id())
    try:
        await WebhookWorker(
            dispatcher,
            poll_interval=timedelta(seconds=settings.webhook_poll_interval_seconds),
        ).run(stop)
    finally:
        await client.aclose()
        await engine.dispose()


def _worker_id() -> str:
    return f"webhook-{os.getpid()}-{uuid4().hex[:8]}"


def _install_stop(stop: asyncio.Event) -> None:
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)


if __name__ == "__main__":
    main()
