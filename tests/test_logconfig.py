"""Logging: text and JSON records on stderr, one idempotent handler beside foreign ones, Luigi's loggers by name."""

import io
import json
import logging
import re

import pytest

from dare.logconfig import setup
from dare.schema import LogFormat, LoggingSection, LogLevel


def dare_handlers() -> list[logging.Handler]:
    return [handler for handler in logging.getLogger().handlers if type(handler).__name__ == "_StderrHandler"]


def test_text_records_go_to_stderr(capsys: pytest.CaptureFixture[str]) -> None:
    setup(LoggingSection())
    logging.getLogger("dare.example").info("hello %s", "world")
    captured = capsys.readouterr()
    assert captured.out == ""
    assert re.fullmatch(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d{3} INFO dare\.example: hello world\n", captured.err)


def test_json_records_carry_time_level_logger_message_and_exception(capsys: pytest.CaptureFixture[str]) -> None:
    setup(LoggingSection(format=LogFormat.JSON))
    try:
        raise ValueError("broken")
    except ValueError:
        logging.getLogger("dare.example").exception("failed")
    entry = json.loads(capsys.readouterr().err)
    assert sorted(entry) == ["exception", "level", "logger", "message", "time"]
    assert (entry["level"], entry["logger"], entry["message"]) == ("ERROR", "dare.example", "failed")
    assert entry["exception"].endswith("ValueError: broken")
    assert entry["time"].endswith("+00:00")


def test_setup_twice_keeps_one_reconfigured_handler_beside_foreign_ones(caplog: pytest.LogCaptureFixture) -> None:
    foreign = [handler for handler in logging.getLogger().handlers if handler not in dare_handlers()]
    setup(LoggingSection())
    setup(LoggingSection(format=LogFormat.JSON, level=LogLevel.DEBUG))
    (handler,) = dare_handlers()
    assert type(handler.formatter).__name__ == "_JsonFormatter"
    assert logging.getLogger().level == logging.DEBUG
    assert all(handler in logging.getLogger().handlers for handler in foreign)


def test_handler_follows_the_current_stderr(monkeypatch: pytest.MonkeyPatch) -> None:
    setup(LoggingSection())
    later = io.StringIO()
    monkeypatch.setattr("sys.stderr", later)
    logging.getLogger("dare.example").warning("after the swap")
    assert later.getvalue().endswith("WARNING dare.example: after the swap\n")


def test_luigi_loggers_take_the_configured_level() -> None:
    setup(LoggingSection())
    assert [logging.getLogger(name).level for name in ("luigi", "luigi-interface")] == [logging.WARNING] * 2
    setup(LoggingSection(luigi_level=LogLevel.ERROR))
    assert [logging.getLogger(name).level for name in ("luigi", "luigi-interface")] == [logging.ERROR] * 2
