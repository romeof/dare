"""A project's entry point on dare's exported helpers (`orchards.py`): `cli.start` over the project's own root, a
configuration error one located line and exit code 1 through `cli.exit_on_error`, the root's logging section found by
type, and log formats registered by name, an unknown name refused at load and by `logconfig.setup`, which then leaves
logging as it was. Each test gives every root handler back its level and formatter, so the module leaves logging as it
found it."""

import argparse
import functools
import logging
import re
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import orchards
import pytest
from orchards import BRIEF, OrchardsWorkflow, WeightsSection
from test_project import write_yaml
from test_protocol import Sources, orchards_root

from dare import ConfigError, Frozen, LoggingSection, LogLevel, Workflow, cli, load_config, logconfig

type Register = Callable[[str, Callable[[], logging.Formatter]], None]

LOGGER = "tests.entry"
TERSE = "terse"  # a format of the test's own, registered beside the built-ins and the project's


class Plain(Frozen):
    """A project root without a logging section."""

    weights: WeightsSection


class Doubled(Frozen):
    """A project root with two logging sections."""

    weights: WeightsSection
    first: LoggingSection
    second: LoggingSection


@pytest.fixture(autouse=True, scope="module")
def logging_unchanged() -> Iterator[None]:
    """Fail the module's last teardown unless logging is as its first test found it. A module fixture is set up before,
    and torn down after, every function fixture of the module, so it sees what `restore_logging` and `restore_handlers`
    leave; pytest attaches the same capture handlers in every phase, so the handler lists compare equal."""
    before = logging_state()
    yield
    assert logging_state() == before


@pytest.fixture(autouse=True)
def restore_handlers() -> Iterator[None]:
    """Give each root handler back its level and formatter: `cli.start` and `logconfig.setup` re-set the formatter of
    the DARE handler they find on the root, and `restore_logging` restores only the handler list, the root's level and
    Luigi's levels."""
    handlers, settings, _, _ = logging_state()
    yield
    for handler, (level, formatter) in zip(handlers, settings, strict=True):
        handler.setLevel(level)
        handler.setFormatter(formatter)


@pytest.fixture
def register_format() -> Iterator[Register]:
    """`register_format(name, factory)`: register a test-only log format; every format registered this way is removed
    at teardown, so a case reads the one registry `logconfig.formatter` reads."""
    names: list[str] = []

    def add(name: str, factory: Callable[[], logging.Formatter]) -> None:
        logconfig.register_format(name, factory)
        names.append(name)

    yield add
    for name in names:
        logconfig.FORMATS.pop(name, None)


def arguments(*argv: str) -> argparse.Namespace:
    """The configuration arguments of a project's command line, parsed."""
    parser = argparse.ArgumentParser()
    cli.add_arguments(parser)
    return parser.parse_args(argv)


def orchards_data(tmp_path: Path) -> dict[str, Any]:
    """The orchards project's configuration as a file holds it, its sources and outputs under `tmp_path`."""
    root = orchards_root(Sources(tmp_path / "harvest", tmp_path / "yields"), tmp_path / "out")
    return root.model_dump(mode="json")


def is_dares(handler: logging.Handler) -> bool:
    return type(handler).__name__ == "_StderrHandler"


def logging_state() -> tuple[list[logging.Handler], list[tuple[int, logging.Formatter | None]], int, list[int]]:
    """The root's handlers, each one's level and formatter, the root's level and Luigi's levels."""
    handlers = list(logging.getLogger().handlers)
    settings = [(handler.level, handler.formatter) for handler in handlers]
    luigi = [logging.getLogger(name).level for name in ("luigi", "luigi-interface")]
    return handlers, settings, logging.getLogger().level, luigi


def unknown(path: str) -> str:
    """The refusal of the format name `absent` at `path`, naming every format registered when it is called."""
    return f"{path}: unknown log format 'absent'; registered log formats: {', '.join(sorted(logconfig.FORMATS))}"


def test_a_configuration_error_is_one_located_line_and_exit_code_1(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, capsys: pytest.CaptureFixture[str]
) -> None:
    data = orchards_data(tmp_path)
    data["weights"]["scale"] = 0
    config = write_yaml(tmp_path / "orchards.yaml", data)
    with pytest.raises(SystemExit) as caught:
        orchards.main(["--config", str(config)])
    assert caught.value.code == 1
    errors = [record for record in caplog.records if record.levelno >= logging.ERROR]
    assert [record.getMessage() for record in errors] == [f"{config}: weights.scale: Input should be greater than 0"]
    assert errors[0].exc_info is None
    assert "Traceback" not in capsys.readouterr().err


def test_a_registered_format_formats_the_records_once_logging_format_names_it(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    data = orchards_data(tmp_path)
    data["logging"]["format"] = BRIEF
    root = cli.start(arguments("--config", str(write_yaml(tmp_path / "orchards.yaml", data))), OrchardsWorkflow)
    assert root.logging.format == BRIEF
    capsys.readouterr()
    logging.getLogger(LOGGER).info("hello %s", "orchards")
    assert capsys.readouterr().err == f"INFO {LOGGER}: hello orchards\n"


def test_an_unknown_format_is_refused_at_load_where_it_is_set(tmp_path: Path, register_format: Register) -> None:
    register_format(TERSE, functools.partial(logging.Formatter, "%(message)s"))
    data = orchards_data(tmp_path)
    data["logging"]["format"] = "absent"
    config = write_yaml(tmp_path / "orchards.yaml", data)
    with pytest.raises(ConfigError) as caught:
        load_config(OrchardsWorkflow, config, [], [])
    assert str(caught.value) == f"{config}: {unknown('logging.format')}"
    assert TERSE in str(caught.value)


@pytest.mark.parametrize("configured", [False, True])
def test_setup_refuses_an_unknown_format_leaving_logging_as_it_was(
    monkeypatch: pytest.MonkeyPatch, register_format: Register, configured: bool
) -> None:
    register_format(TERSE, functools.partial(logging.Formatter, "%(message)s"))
    root = logging.getLogger()
    if configured:
        logconfig.setup(LoggingSection(format=TERSE, level=LogLevel.DEBUG))
    else:
        monkeypatch.setattr(root, "handlers", [handler for handler in root.handlers if not is_dares(handler)])
    before = logging_state()
    with pytest.raises(ConfigError) as caught:
        logconfig.setup(LoggingSection(format="absent", level=LogLevel.ERROR, luigi_level=LogLevel.ERROR))
    assert str(caught.value) == unknown("format")
    assert logging_state() == before


def test_a_format_name_is_registered_once(register_format: Register) -> None:
    with pytest.raises(ValueError, match="log format 'text' is already registered"):
        register_format("text", logging.Formatter)
    register_format(TERSE, logging.Formatter)
    with pytest.raises(ValueError, match=f"log format '{TERSE}' is already registered"):
        register_format(TERSE, logging.Formatter)


def test_a_root_without_a_logging_section_keeps_the_defaults(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    config = write_yaml(tmp_path / "plain.yaml", {"weights": {"scale": 2.0}})
    assert cli.start(arguments("--config", str(config)), Plain) == Plain(weights=WeightsSection(scale=2.0))
    assert logging.getLogger().level == logging.INFO
    capsys.readouterr()
    logging.getLogger(LOGGER).info("hello")
    assert re.fullmatch(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d{3} INFO tests\.entry: hello\n", capsys.readouterr().err)


def test_a_root_with_two_logging_sections_is_refused(tmp_path: Path) -> None:
    config = write_yaml(tmp_path / "doubled.yaml", {"weights": {"scale": 2.0}, "first": {}, "second": {}})
    with pytest.raises(ValueError, match="a root holds one logging section; Doubled holds first, second"):
        cli.start(arguments("--config", str(config)), Doubled)


def test_start_without_a_model_gives_dares_workflow(repo_root: Path) -> None:
    root = cli.start(arguments("--config", "configs/workflow.yaml", "--overlay", "configs/formats/hdf5.yaml"))
    assert isinstance(root, Workflow)
