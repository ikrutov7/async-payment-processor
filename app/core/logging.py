import logging
import re

import structlog

from app.core.config import Settings

_USERINFO_URL = re.compile(
    r"([a-z][a-z0-9+.-]*://)[^\s/@]+(?::[^\s/@]*)?@",
    re.IGNORECASE,
)

_LEVELS: dict[str, int] = {
    "DEBUG": logging.DEBUG,
    "INFO": logging.INFO,
    "WARNING": logging.WARNING,
    "ERROR": logging.ERROR,
}


def redact_secrets(text: str) -> str:
    """Remove userinfo from URLs so a driver error can be logged."""
    return _USERINFO_URL.sub(r"\1***@", text)


def configure_logging(settings: Settings) -> None:
    """Send structured logs to stdout.

    Production renders JSON. Local and test render a console line unless
    ``LOG_JSON`` is set. The logger writes directly to stdout so a later
    Uvicorn logging dict does not drop these events.
    """
    if settings.log_json is None:
        json_logs = settings.environment == "production"
    else:
        json_logs = settings.log_json
    renderer: structlog.types.Processor = (
        structlog.processors.JSONRenderer() if json_logs else structlog.dev.ConsoleRenderer()
    )
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            renderer,
        ],
        wrapper_class=structlog.make_filtering_bound_logger(_LEVELS[settings.log_level]),
        logger_factory=structlog.PrintLoggerFactory(),
        cache_logger_on_first_use=False,
    )


def bind_request_context(*, request_id: str) -> None:
    structlog.contextvars.clear_contextvars()
    structlog.contextvars.bind_contextvars(request_id=request_id)


def clear_request_context() -> None:
    structlog.contextvars.clear_contextvars()
