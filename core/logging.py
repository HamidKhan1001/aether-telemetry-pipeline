"""Structured JSON logging configuration for the Aether Telemetry Pipeline.

Mirrors the logging setup from ``aether-worker-pool`` so that both services
emit consistent, machine-parseable JSON log records.

Usage::

    from core.logging import configure_logging, get_logger

    configure_logging(log_level="INFO")
    logger = get_logger(__name__)
    logger.info("consumer_started", poll_interval_ms=500)
"""

from __future__ import annotations

import logging
import sys
from typing import Any

import structlog
from structlog.types import EventDict, Processor


def _add_service_context(
    logger: Any,
    method: str,
    event_dict: EventDict,
) -> EventDict:
    """Inject static service metadata into every log record."""
    event_dict.setdefault("service", "aether-telemetry-pipeline")
    return event_dict


def _drop_color_message_key(
    logger: Any,
    method: str,
    event_dict: EventDict,
) -> EventDict:
    """Remove the ``color_message`` key injected by uvicorn-style formatters."""
    event_dict.pop("color_message", None)
    return event_dict


def configure_logging(log_level: str = "INFO") -> None:
    """Bootstrap structlog and the stdlib ``logging`` module.

    Args:
        log_level: Case-insensitive Python log level string.
    """
    numeric_level = getattr(logging, log_level.upper(), logging.INFO)

    shared_processors: list[Processor] = [
        structlog.contextvars.merge_contextvars,
        structlog.stdlib.add_logger_name,
        structlog.stdlib.add_log_level,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
        structlog.processors.StackInfoRenderer(),
        _add_service_context,
        _drop_color_message_key,
        structlog.processors.UnicodeDecoder(),
    ]

    structlog.configure(
        processors=shared_processors
        + [
            structlog.stdlib.ProcessorFormatter.wrap_for_formatter,
        ],
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=True,
    )

    formatter = structlog.stdlib.ProcessorFormatter(
        foreign_pre_chain=shared_processors,
        processors=[
            structlog.stdlib.ProcessorFormatter.remove_processors_meta,
            structlog.processors.JSONRenderer(),
        ],
    )

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(formatter)

    root_logger = logging.getLogger()
    root_logger.handlers.clear()
    root_logger.addHandler(handler)
    root_logger.setLevel(numeric_level)

    logging.getLogger("uvicorn").setLevel(logging.WARNING)
    logging.getLogger("uvicorn.access").setLevel(logging.WARNING)
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)


def get_logger(name: str) -> structlog.stdlib.BoundLogger:
    """Return a structlog bound logger for the given component name.

    Args:
        name: Typically ``__name__`` of the calling module.

    Returns:
        A :class:`structlog.stdlib.BoundLogger` enriched with the component
        name in every emitted log record.
    """
    return structlog.get_logger(name)
