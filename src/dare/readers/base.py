"""The reader contract: the abstract base every format implements, and the checks readers share at open.

A reader turns an opaque `source` string into validated batches. The core never looks inside the source: `resolve`
asks the reader which files it reads (for keys and provenance), and `batches` drives the reader's raw units through
the conversion and the data contract, so no reader can skip validation.
"""

import re
from abc import ABC, abstractmethod
from collections.abc import Generator, Iterable, Mapping
from dataclasses import replace
from pathlib import Path, PurePath
from typing import Any, ClassVar, final

from numpy.typing import NDArray

from dare.contract import Batch, equal_length, validate_batch
from dare.errors import Location, ReaderError
from dare.schema import Column, Frozen

_EXHAUSTED = object()
_NAME_RUNS = re.compile(r"\d+|\D+")  # a name's runs of digits and of other characters


class NoOptions(Frozen):
    """The options model of a reader that takes none."""


class MemoryMapOptions(Frozen):
    """Read through a memory map instead of sequential reads."""

    memory_map: bool = False


class Reader(ABC):
    """Base of every format's reader.

    A subclass declares its registry `name`, its `Options` model, the exception classes its library raises on a corrupt
    or foreign file (`LIBRARY_ERRORS`, specific classes only), and implements `_find` and `_iter_raw`. `_iter_raw`
    opens every handle in a `with` (closing the generator releases it; NPY's mapped mode keeps its maps until the
    generator and its batches are released), calls `require_columns` before its first unit (JSON Lines, which has no
    header, calls none), projects the contract columns by name and yields one stored unit at a time; a yielded unit owns
    its memory or views memory the reader never writes again, since prefetched units wait in a queue while the next one
    is read. A reader that reads its files one after another calls `_begin_file(path)` before opening each, so an error
    names that file (the Parquet reader does, for a part directory).
    """

    name: ClassVar[str]
    Options: ClassVar[type[Frozen]] = NoOptions
    LIBRARY_ERRORS: ClassVar[tuple[type[Exception], ...]] = ()

    def __init__(self, source: str, options: Frozen, columns: tuple[Column, ...], batch_rows: int) -> None:
        self.source = source
        self.options = options
        self.columns = columns
        self.names = tuple(column.name for column in columns)
        self.batch_rows = batch_rows
        self._location = Location(source, 0, 0)

    @property
    def location(self) -> Location:
        """The unit being read: its source (the part being read, in a part directory), batch index and first row, kept
        by `batches`; the configured source, batch 0, row 0 before the first."""
        return self._location

    @final
    def resolve(self) -> tuple[Path, ...]:
        """The files this reader reads, in natural name order (`natural_key`); none, or a source that cannot be
        searched, is a `ReaderError` at the configured source, batch 0, row 0, even after a stream has moved the
        location to a part."""
        location = Location(self.source, 0, 0)
        try:
            files = tuple(sorted(self._find(), key=natural_key))
        except OSError as exc:
            raise ReaderError(location, f"cannot search the source: {describe_error(exc)}") from exc
        if not files:
            raise ReaderError(location, "source not found: no file to read")
        return files

    @final
    def batches(self) -> Generator[Batch, None, None]:
        """The validated batches of the source; a library error while reading becomes a located `ReaderError`."""
        self._location = Location(self.source, 0, 0)
        raw = self._iter_raw()
        index = 0
        first_row = 0
        try:
            while True:
                self._location = Location(self._location.source, index, first_row)
                try:
                    item = next(raw, _EXHAUSTED)
                    if item is _EXHAUSTED:
                        return
                    arrays = self._to_arrays(item, self._location)
                except self.LIBRARY_ERRORS as exc:
                    raise ReaderError(self._location, describe_error(exc)) from exc
                batch = validate_batch(arrays, self.columns, self._location)
                yield batch
                index += 1
                first_row += batch.rows
        finally:
            raw.close()

    @abstractmethod
    def _find(self) -> Iterable[Path]:
        """The files the source names; empty when it names none."""

    @abstractmethod
    def _iter_raw(self) -> Generator[Any, None, None]:
        """The source's stored units, one at a time, projected to the contract columns."""

    def _begin_file(self, path: Path) -> None:
        """`path` is the file read from now on: the location names it, keeping the batch index and first row."""
        self._location = replace(self._location, source=str(path))

    def _to_arrays(self, item: Any, location: Location) -> Mapping[str, NDArray[Any]]:
        """One raw unit as arrays in contract column order; identity for readers that yield arrays."""
        arrays: Mapping[str, NDArray[Any]] = item
        return arrays


class SingleFileReader(Reader):
    """Opt-in base of a reader whose source is one file; the `Reader` contract itself assumes no layout."""

    def _find(self) -> Iterable[Path]:
        path = Path(self.source)
        return (path,) if path.is_file() else ()

    def _file(self) -> Path:
        (path,) = self.resolve()
        return path


def require_columns(available: Iterable[str], columns: tuple[Column, ...], location: Location) -> None:
    """Every contract column is among the names the source provides; the first absent one is a `ReaderError`."""
    present = set(available)
    for column in columns:
        if column.name not in present:
            raise ReaderError(location.at(column.name), "the source has no such column")


def common_length(shapes: Mapping[str, tuple[int, ...]], location: Location) -> int:
    """The one length of the stored 1-D arrays, checked at open before any row is read."""
    return equal_length(shapes, location, ReaderError)


def natural_key(path: PurePath) -> tuple[tuple[tuple[tuple[int, int | str], ...], ...], tuple[str, ...]]:
    """`path`'s sort key, the same on every platform: each name part compares run by run, a digit run as a number and
    before a text run, a text run as case-sensitive text (a name without digits is one text run); names whose runs tie
    (`part-01`, `part-1`) keep plain case-sensitive text order."""
    return (
        tuple(
            tuple((0, int(run)) if run.isdecimal() else (1, run) for run in _NAME_RUNS.findall(part))
            for part in path.parts
        ),
        path.parts,
    )


def describe_error(exc: BaseException) -> str:
    """A library exception as one line: its class and its message."""
    return " ".join(f"{type(exc).__name__}: {exc}".split())
