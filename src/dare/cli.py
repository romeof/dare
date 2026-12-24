"""The entry-point layer of `pipeline.py`, `dev/scripts/describe.py` and a project's own entry point: arguments,
startup over a root model, error boundary."""

import argparse
import logging
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import overload

from dare import logconfig
from dare.config import load_config
from dare.errors import DareError
from dare.schema import Frozen, LoggingSection, Workflow

logger = logging.getLogger(__name__)


def add_arguments(parser: argparse.ArgumentParser) -> None:
    """The configuration arguments: a base workflow, overlays and single-value overrides."""
    parser.add_argument("--config", type=Path, required=True, help="base workflow YAML")
    parser.add_argument(
        "--overlay",
        type=Path,
        action="append",
        default=[],
        help="YAML merged over the base, in order (repeatable); mappings merge, lists and values replace",
    )
    parser.add_argument(
        "--set",
        dest="sets",
        action="append",
        default=[],
        metavar="DOTTED.KEY=VALUE",
        help="set one mapping value to a YAML 1.1 scalar (repeatable): quote strings YAML would retype ('no', 'yes'); "
        "010 is octal (8), and 1e5 stays a string (a float needs a dot, and its exponent a sign: 1.0e+5); lists cannot "
        "be addressed, so rules, which are lists, change through an overlay",
    )


@overload
def start(args: argparse.Namespace) -> Workflow: ...


@overload
def start[M: Frozen](args: argparse.Namespace, model: type[M]) -> M: ...


def start(args: argparse.Namespace, model: type[Frozen] = Workflow) -> Frozen:
    """Logging from the defaults (so a configuration error has a handler), the validated root `model` (dare's workflow
    by default, or a project's root), then logging from the root's one `LoggingSection` field, found by type: a root
    without one keeps the defaults, and one with two is a `ValueError`."""
    logconfig.setup(LoggingSection())
    root = load_config(model, args.config, args.overlay, args.sets)
    sections = {name: value for name, value in root if isinstance(value, LoggingSection)}
    if len(sections) > 1:
        raise ValueError(f"a root holds one logging section; {type(root).__name__} holds {', '.join(sections)}")
    if sections:
        (section,) = sections.values()
        logconfig.setup(section)
    return root


@contextmanager
def exit_on_error() -> Iterator[None]:
    """The boundary of an entry point: a `DareError` becomes one located ERROR line and exit code 1, without a
    traceback (a graph's `GraphError` one line naming its failed tasks with their errors and its blocked ones); every
    other exception propagates."""
    try:
        yield
    except DareError as exc:
        logger.error("%s", exc)
        raise SystemExit(1) from exc
