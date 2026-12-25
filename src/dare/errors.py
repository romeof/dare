"""DARE's exception hierarchy, the location a reader, contract or rule failure points to, the one-line text of a
wrapped exception, and the cleanup helpers that raise a failure or attach it to the exception propagating past it
(`raise_or_attach`, `attach`, logging under `dare.errors`; `propagating_error`).

`DareError` subclasses `Exception` only, never `ValueError` or `AssertionError`: Pydantic then propagates it unchanged
out of a model validator, and no reader's `LIBRARY_ERRORS` tuple can wrap it.
"""

import logging
from collections.abc import Mapping
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING

from dare.constants import FLAT_PARTITION

if TYPE_CHECKING:  # the graph module imports this one
    from dare.graph import Outcome

logger = logging.getLogger(__name__)


class DareError(Exception):
    """Base of every error DARE raises on purpose."""


class ConfigError(DareError):
    """A configuration value is invalid; rendered `<source>: <dotted.path>: <message>`, empty parts omitted."""

    def __init__(self, path: str, message: str, source: str | None = None) -> None:
        super().__init__(path, message, source)
        self.path = path
        self.message = message
        self.source = source

    def __str__(self) -> str:
        return ": ".join(part for part in (self.source, self.path, self.message) if part)


@dataclass(frozen=True)
class Location:
    """Where a failure happened: the source, the batch index and its first and last rows, counted from the start of the
    partition `partition` (the reader's unit; the stream's batch for a rule's refusal), and the column."""

    source: str
    batch: int
    first_row: int
    last_row: int | None = None
    column: str | None = None
    partition: str = FLAT_PARTITION

    def spanning(self, rows: int) -> "Location":
        """This location with its last row known; an empty unit keeps the unknown form."""
        return replace(self, last_row=self.first_row + rows - 1) if rows > 0 else self

    def at(self, column: str) -> "Location":
        """This location narrowed to one column."""
        return replace(self, column=column)

    def __str__(self) -> str:
        last = "?" if self.last_row is None else str(self.last_row)
        where = f"source={self.source}"
        if self.partition != FLAT_PARTITION:
            where = f"{where} partition={self.partition}"
        text = f"{where} batch={self.batch} rows={self.first_row}-{last}"
        return text if self.column is None else f"{text} column={self.column}"


class LocatedError(DareError):
    """A failure tied to a `Location`; rendered `<location>: <message>`."""

    def __init__(self, location: Location, message: str) -> None:
        super().__init__(location, message)
        self.location = location
        self.message = message

    def __str__(self) -> str:
        return f"{self.location}: {self.message}"


class ReaderError(LocatedError):
    """A source cannot be found, opened or read as its reader expects."""


class ContractError(LocatedError):
    """A batch or a stored schema violates the declared data contract."""


class RuleError(LocatedError):
    """A rule whose `on_violation` is `fail` refuses a row."""


class StreamError(DareError):
    """A prefetching stream iterated before its `with` block is entered, or whose producer did not stop."""


class TargetError(DareError):
    """A task target cannot be published, is missing, or is not a task output."""


class ProvenanceError(DareError):
    """The manifest cannot be built."""


class GraphError(DareError):
    """A task of a project's graph failed: raised after the last task that could run, `message` one line naming each
    failed task with its error, then the blocked tasks, and `outcomes` every task's `Outcome` by name. Both are its
    `args`, from which unpickling rebuilds it, so the error pickles when its outcomes do. `outcomes` is its own
    dict, a copy of the mapping given, whatever that mapping's type."""

    def __init__(self, message: str, outcomes: Mapping[str, "Outcome"]) -> None:
        self.message = message
        self.outcomes = dict(outcomes)
        super().__init__(message, self.outcomes)

    def __str__(self) -> str:
        return self.message


def describe_error(exc: BaseException) -> str:
    """A library exception as one line: its class and its message."""
    return " ".join(f"{type(exc).__name__}: {exc}".split())


def raise_or_attach(failure: BaseException, propagating: BaseException | None, message: str) -> None:
    if propagating is None:
        raise failure
    attach(failure, propagating, message)


def attach(failure: BaseException, target: BaseException, message: str) -> None:
    logger.error("%s: %r", message, failure)
    target.add_note(f"{message}: {failure!r}")


def propagating_error(exc: BaseException | None) -> BaseException | None:
    """The exception a cleanup must not replace: `exc`, or None for `GeneratorExit`, which only tells a generator its
    caller closed it, so a cleanup failure there is raised from `close()`."""
    return None if isinstance(exc, GeneratorExit) else exc
