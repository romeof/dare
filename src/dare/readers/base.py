"""The reader contract: the abstract base every format implements, and the checks readers share at open.

A reader turns an opaque `source` string into validated batches. A source is a sequence of partitions, each known by a
label unique within it; a source without partitions is the one-partition case, read by the same code. The core never
looks inside the source: `resolve` asks the reader which files it reads (for keys and provenance), `partitions` lists
the labels, and `batches` and `read_partition` drive the reader's raw units through the conversion and the data
contract, so no reader can skip validation.
"""

import re
from abc import ABC, abstractmethod
from collections.abc import Generator, Iterable, Mapping
from dataclasses import replace
from pathlib import Path, PurePath
from typing import Any, ClassVar, final

from numpy.typing import NDArray

from dare.constants import FLAT_PARTITION
from dare.contract import Batch, Partition, equal_length, validate_batch
from dare.errors import Location, ReaderError, describe_error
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
    names that file (the Parquet reader does, for a part directory). A `PartitionedReader` subclass implements
    `_partitions` and `_iter_partition` instead of `_iter_raw`, and `_iter_partition` takes over the duties stated here
    for `_iter_raw`. A reader that widens a column's stored integer dtype to the contract's declares it (`widened`).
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
        self._label: Partition = FLAT_PARTITION

    @property
    def location(self) -> Location:
        """The unit being read: its source (the part being read, in a part directory), batch index and first row, kept
        by `batches` and `read_partition`; the configured source, batch 0, row 0 before the first."""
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
    def partitions(self) -> tuple[Partition, ...]:
        """The labels of the source's partitions in natural order (each label compared as `natural_key` compares a
        name), the order every stream reads them in: deterministic, the same in every process. Read from metadata,
        never from the payload (`_listed` holds the checks)."""
        return tuple(sorted(self._listed(), key=lambda label: (_runs(label), label)))

    @final
    def batches(self) -> Generator[Batch, None, None]:
        """The validated batches of the source, partition after partition, each stamped with its partition's label; a
        library error while reading becomes a located `ReaderError`."""
        yield from self._validated(self._iter_raw(), None)

    @final
    def read_partition(self, label: Partition) -> Generator[Batch, None, None]:
        """The partition `label` read again, whole: its validated batches in stored order, each stamped `label`, rows
        numbered from 0 for this read. The batches are the reader's units as `batches` yields them, not re-cut to
        `batch_rows`: a partition without rows yields no batch where the reader yields no unit, and a zero-row batch
        where it yields an empty one.

        A label the source does not list is a `ReaderError` raised by this call. Each call lists the source again, opens
        its own handles, released when the generator ends or is closed, and keeps nothing between calls: repeated
        calls, and a reader built from the same section in another process, give identical batches. Errors are located
        through the reader's `location`, as in the stream, so one reader serves one read at a time for exact locations.
        """
        if label not in self._listed():
            raise ReaderError(Location(self.source, 0, 0), f"no partition {label!r} in the source")
        return self._validated(self._iter_partition(label), label)

    def widened(self) -> frozenset[str]:
        """The contract columns whose stored integer dtype this reader widens to the contract's; declared, so the
        target's manifest records them, never silent. None by default."""
        return frozenset()

    @final
    def _listed(self) -> tuple[Partition, ...]:
        """The labels `_partitions` gives, in its order. No label, a label that is not a string, or a label listed
        twice is a `ReaderError` at the configured source, batch 0, row 0, as is an `OSError` or a library error raised
        while listing."""
        location = Location(self.source, 0, 0)
        errors: tuple[type[Exception], ...] = (OSError, *self.LIBRARY_ERRORS)
        try:
            labels = tuple(self._partitions())
        except errors as exc:
            raise ReaderError(location, f"cannot list the partitions: {describe_error(exc)}") from exc
        if not labels:
            raise ReaderError(location, "no partition to read")
        seen: set[Partition] = set()
        for label in labels:
            if not isinstance(label, str):  # checked first: an unhashable label is refused here, located
                raise ReaderError(location, f"partition label {label!r} is not a string (got {type(label).__name__})")
            if label in seen:
                raise ReaderError(location, f"partition label {label!r} is listed twice")
            seen.add(label)
        return labels

    @final
    def _validated(self, raw: Generator[Any, None, None], label: Partition | None) -> Generator[Batch, None, None]:
        """`raw`'s units converted, validated and stamped with `label`, or with the label `PartitionedReader._iter_raw`
        recorded for the unit when `label` is None; the location counts batches and rows from 0 and names the unit
        being read. Closing this generator closes `raw`."""
        self._location = Location(self.source, 0, 0)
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
                batch = validate_batch(arrays, self.columns, self._location, self._label if label is None else label)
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

    def _partitions(self) -> tuple[Partition, ...]:
        """The labels of the source's partitions, in any order, from metadata only: one flat partition by default."""
        return (FLAT_PARTITION,)

    def _iter_partition(self, label: Partition) -> Generator[Any, None, None]:
        """The stored units of the partition `label`, one at a time, projected to the contract columns: the whole
        source by default."""
        return self._iter_raw()

    def _begin_file(self, path: Path) -> None:
        """`path` is the file read from now on: the location names it, keeping the batch index and first row."""
        self._location = replace(self._location, source=str(path))

    def _to_arrays(self, item: Any, location: Location) -> Mapping[str, NDArray[Any]]:
        """One raw unit as arrays in contract column order; identity for readers that yield arrays."""
        arrays: Mapping[str, NDArray[Any]] = item
        return arrays


class PartitionedReader(Reader):
    """Base of a reader whose source holds several partitions: it lists their labels (`_partitions`, metadata only) and
    reads one partition's units (`_iter_partition`). The final `_iter_raw` reads the partitions in `partitions()` order
    and records each one's label before its first unit, so every unit, and every batch, holds rows of one partition. A
    partitioned reader of one file derives from both bases, this one first: `class X(PartitionedReader,
    SingleFileReader)`."""

    @final
    def _iter_raw(self) -> Generator[Any, None, None]:
        for label in self.partitions():
            self._label = label
            yield from self._iter_partition(label)

    @abstractmethod
    def _partitions(self) -> tuple[Partition, ...]:
        """The labels of the source's partitions, in any order, from metadata only."""

    @abstractmethod
    def _iter_partition(self, label: Partition) -> Generator[Any, None, None]:
        """The stored units of the partition `label`, one at a time, projected to the contract columns."""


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
    return tuple(_runs(part) for part in path.parts), path.parts


def _runs(name: str) -> tuple[tuple[int, int | str], ...]:
    """`name`'s run key: its runs of digits, each a number, and of other characters, each text."""
    return tuple((0, int(run)) if run.isdecimal() else (1, run) for run in _NAME_RUNS.findall(name))
