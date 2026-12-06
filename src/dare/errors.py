"""DARE's exception hierarchy, the location a reader or contract failure points to, and the one-line text of a wrapped
exception.

`DareError` subclasses `Exception` only, never `ValueError` or `AssertionError`: Pydantic then propagates it unchanged
out of a model validator, and no reader's `LIBRARY_ERRORS` tuple can wrap it.
"""

from dataclasses import dataclass, replace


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
    """Where a failure happened: the source, the batch index and its first and last global rows, the column."""

    source: str
    batch: int
    first_row: int
    last_row: int | None = None
    column: str | None = None

    def spanning(self, rows: int) -> "Location":
        """This location with its last row known; an empty unit keeps the unknown form."""
        return replace(self, last_row=self.first_row + rows - 1) if rows > 0 else self

    def at(self, column: str) -> "Location":
        """This location narrowed to one column."""
        return replace(self, column=column)

    def __str__(self) -> str:
        last = "?" if self.last_row is None else str(self.last_row)
        text = f"source={self.source} batch={self.batch} rows={self.first_row}-{last}"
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


class StreamError(DareError):
    """A prefetching stream iterated before its `with` block is entered, or whose producer did not stop."""


class TargetError(DareError):
    """A task target cannot be published, is missing, or is not a task output."""


class ProvenanceError(DareError):
    """The manifest cannot be built."""


def describe_error(exc: BaseException) -> str:
    """A library exception as one line: its class and its message."""
    return " ".join(f"{type(exc).__name__}: {exc}".split())
