"""The entry-point layer shared by `pipeline.py` and `scripts/describe.py`: arguments, startup, the error boundary."""

import argparse
import logging
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from dare import logconfig
from dare.config import load_workflow
from dare.errors import DareError
from dare.schema import LoggingSection, Workflow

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


def start(args: argparse.Namespace) -> Workflow:
    """Logging from the defaults (so a configuration error has a handler), the validated workflow, then logging from
    its own section."""
    logconfig.setup(LoggingSection())
    workflow = load_workflow(args.config, args.overlay, args.sets)
    logconfig.setup(workflow.logging)
    return workflow


@contextmanager
def exit_on_error() -> Iterator[None]:
    """The boundary of an entry point: a `DareError` becomes one located ERROR line and exit code 1, without a
    traceback; every other exception propagates."""
    try:
        yield
    except DareError as exc:
        logger.error("%s", exc)
        raise SystemExit(1) from exc
