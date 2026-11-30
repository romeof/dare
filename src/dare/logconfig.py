"""Logging: one DARE handler on the root logger, writing text or JSON records to stderr; Luigi's loggers by name.

Standard output carries only the scripts' data products. Luigi's loggers stay at their configured level (WARNING by
default) and are never disabled; they are set by name, so this module does not import the library.
"""

import json
import logging
import sys
from datetime import UTC, datetime
from typing import TextIO

from dare.constants import LOG_TEXT_FORMAT, LUIGI_LOGGERS
from dare.schema import LogFormat, LoggingSection


def setup(section: LoggingSection) -> None:
    """Configure logging from `section`. Idempotent: the DARE handler is found again by its class and reconfigured,
    and foreign root handlers (a test runner's capture handlers) are left untouched."""
    root = logging.getLogger()
    handler = next((handler for handler in root.handlers if isinstance(handler, _StderrHandler)), None)
    if handler is None:
        handler = _StderrHandler()
        root.addHandler(handler)
    handler.setFormatter(_JsonFormatter() if section.format is LogFormat.JSON else logging.Formatter(LOG_TEXT_FORMAT))
    root.setLevel(section.level)
    for name in LUIGI_LOGGERS:
        logging.getLogger(name).setLevel(section.luigi_level)


class _StderrHandler(logging.StreamHandler[TextIO]):
    """DARE's root handler. It writes to whatever `sys.stderr` is when a record arrives, so a handler created while
    stderr was redirected never writes to a stream closed since."""

    def __init__(self) -> None:
        super().__init__(sys.stderr)

    def emit(self, record: logging.LogRecord) -> None:
        self.stream = sys.stderr
        super().emit(record)


class _JsonFormatter(logging.Formatter):
    """One JSON object per record: UTC time, level, logger, message and, when present, the exception."""

    def format(self, record: logging.LogRecord) -> str:
        entry = {
            "time": datetime.fromtimestamp(record.created, UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        if record.exc_info:
            entry["exception"] = self.formatException(record.exc_info)
        return json.dumps(entry)
