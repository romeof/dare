"""Logging: one DARE handler on the root logger, writing records to stderr in a registered format (text and JSON
built in, others a project's own through `register_format`); Luigi's loggers by name.

Standard output carries only the scripts' data products. Luigi's loggers stay at their configured level (WARNING by
default) and are never disabled; they are set by name, so this module does not import the library.
"""

import functools
import json
import logging
import sys
from collections.abc import Callable
from datetime import UTC, datetime
from typing import TextIO

from dare.constants import LOG_TEXT_FORMAT, LOGGING_FORMAT, LUIGI_LOGGERS
from dare.errors import ConfigError
from dare.schema import LogFormat, LoggingSection

FORMATS: dict[str, Callable[[], logging.Formatter]] = {}


def setup(section: LoggingSection) -> None:
    """Configure logging from `section`. Idempotent: the DARE handler is found again by its class and reconfigured,
    and foreign root handlers (a test runner's capture handlers) are left untouched. The format is looked up first, so
    an unknown name, a `ConfigError` at `format`, leaves logging as it was."""
    chosen = formatter(section.format, LOGGING_FORMAT)
    root = logging.getLogger()
    handler = next((handler for handler in root.handlers if isinstance(handler, _StderrHandler)), None)
    if handler is None:
        handler = _StderrHandler()
        root.addHandler(handler)
    handler.setFormatter(chosen)
    root.setLevel(section.level)
    for name in LUIGI_LOGGERS:
        logging.getLogger(name).setLevel(section.luigi_level)


def register_format(name: str, factory: Callable[[], logging.Formatter]) -> None:
    """Register `factory`, which makes a fresh formatter, under `name`, the value a logging section's `format` selects.
    A format exists once registered, so a project registers it at its module's import, before the configuration naming
    it is loaded; a name registered already, a built-in's included, is a `ValueError`."""
    if name in FORMATS:
        raise ValueError(f"log format {name!r} is already registered")
    FORMATS[name] = factory


def formatter(name: str, path: str) -> logging.Formatter:
    """A fresh formatter of the format registered as `name`; an unknown name is a `ConfigError` at `path`, naming the
    registered formats."""
    factory = FORMATS.get(name)
    if factory is None:
        raise ConfigError(path, f"unknown log format {name!r}; registered log formats: {', '.join(sorted(FORMATS))}")
    return factory()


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


# Seeded here, below `_JsonFormatter`: the registry is declared above every class, so it cannot name one there.
register_format(LogFormat.TEXT, functools.partial(logging.Formatter, LOG_TEXT_FORMAT))
register_format(LogFormat.JSON, _JsonFormatter)
