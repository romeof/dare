"""The reader contract: the abstract base every format implements, and the checks readers share at open.

A reader turns a `source` string into validated batches. The string is opaque to the core, save the path a resource
states relative to its upstream target, which reaches the reader absolute. A source is a sequence of partitions, each
known by a label unique within it; a flat source, whose one partition has no name, is read by the same code. The core
never looks inside the source: `resolve` asks the reader which files it reads (for keys and provenance), `partitions`
lists the labels, `attrs` reads its attributes, and `batches` and `read_partition` drive the reader's raw units through
the conversion and the data contract, so no reader can skip validation. Inside a reader's `session` the source is
listed once and every file the reader opens through `hold` is shared by the session's reads: opened once while the
session retains its handles, else reopened only when read again after another file.
"""

import logging
import re
import threading
from abc import ABC, abstractmethod
from collections.abc import Callable, Generator, Hashable, Iterable, Iterator, Mapping, Sequence
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass, replace
from pathlib import Path, PurePath
from types import MappingProxyType, NoneType
from typing import Any, ClassVar, Self, final

from numpy.typing import NDArray

from dare.constants import FLAT_PARTITION
from dare.contract import Batch, Partition, equal_length, validate_batch
from dare.errors import Location, ReaderError, attach, describe_error, propagating_error, raise_or_attach
from dare.schema import Column, Dtype, Frozen

type Scalar = str | int | float | bool | None

logger = logging.getLogger(__name__)

_EXHAUSTED = object()
_NAME_RUNS = re.compile(r"\d+|\D+")  # a name's runs of digits and of other characters
_SCALARS = (str, int, float, bool, NoneType)  # an attribute value's exact types: subclasses such as np.float64 refused


class NoOptions(Frozen):
    """The options model of a reader that takes none."""


class MemoryMapOptions(Frozen):
    """Read through a memory map instead of sequential reads."""

    memory_map: bool = False


class Reader(ABC):
    """Base of every format's reader.

    A subclass declares its registry `name`, its `Options` model, the exception classes its library raises on a corrupt
    or foreign file (`LIBRARY_ERRORS`, specific classes only), the column dtypes it reads (`DTYPES`, every one by
    default), and implements `_find` and `_iter_raw`. `_iter_raw` opens every handle in a `with` on `self.hold(key,
    opener)`, one key naming one handle and one opener (closing the generator leaves the handle to the session, or
    releases it outside one; NPY's mapped mode keeps its maps until the generator and its batches are released), calls
    `require_columns` before its first unit (JSON Lines, which has no header, calls none), projects the contract columns
    by name and yields one stored unit at a time; a yielded unit owns its memory or views memory the reader never writes
    again, since prefetched units wait in a queue while the next one is read. A held handle is shared by the session's
    reads, so a pass over it starts by rewinding it. A reader that reads its files one after another calls
    `_begin_file(path)` before opening each, so an error names that file (the Parquet reader does, for a part
    directory). A `PartitionedReader` subclass implements `_partitions` and `_iter_partition` instead of `_iter_raw`,
    and `_iter_partition` takes over the duties stated here for `_iter_raw`. A class whose source may list no partition
    accepts that with `ACCEPTS_EMPTY_LISTING = True`, a fact of the class, so no option and no instance decides it; for
    every other class an empty listing is an error. A reader that widens a column's stored integer dtype to the
    contract's declares it (`widened`), and so does one that casts a column in a way that can change a value
    (`converted`); one whose source has attributes returns them from `_attrs`.
    """

    name: ClassVar[str]
    Options: ClassVar[type[Frozen]] = NoOptions
    LIBRARY_ERRORS: ClassVar[tuple[type[Exception], ...]] = ()
    DTYPES: ClassVar[frozenset[Dtype]] = frozenset(Dtype)
    ACCEPTS_EMPTY_LISTING: ClassVar[bool] = False

    def __init__(self, source: str, options: Frozen, columns: tuple[Column, ...], batch_rows: int) -> None:
        self.source = source
        self.options = options
        self.columns = columns
        self.names = tuple(column.name for column in columns)
        self.batch_rows = batch_rows
        self._location = Location(source, 0, 0)
        self._label: Partition = FLAT_PARTITION
        self._session: _Session | None = None

    @property
    def location(self) -> Location:
        """The unit being read: its source (the part being read, in a part directory), its partition, and its batch
        index and first row counted within that partition, kept by `batches` and `read_partition`; the configured
        source, batch 0, row 0 before the first."""
        return self._location

    @final
    @contextmanager
    def session(self, *, retain: bool) -> Iterator[Self]:
        """A session of this reader for the reads inside the block: the source is listed once (`partitions`,
        `read_partition` and the stream share the listing) and every key `hold` opens is shared while its handle stays
        open, so it is opened once unless a one-pass session reads it again after another key.

        With `retain` (a looked-up resource, whose partitions are read again) every held handle stays open until the
        session ends; without it (a streamed resource, read in one pass, or a pulled one, whose consumer may read a
        partition again, reopening its files) a handle stays open after its `with` only until the reader opens a key
        it does not hold, which first closes every idle handle. The session's end closes the idle handles in
        reverse order of opening; a handle still in use (a read left suspended inside its `with`) is closed by that
        `with` at its exit. A close failure is raised, or attached to the exception propagating through the block.

        A session inside a session is a `ValueError`. A reader's reads end before its session starts: a read started
        before, or resumed after, lies outside the session's guarantees."""
        if self._session is not None:
            raise ValueError("a reader's session cannot start inside another session of that reader")
        session = _Session(retain)
        self._session = session
        propagating: BaseException | None = None
        try:
            yield self
        except BaseException as exc:
            propagating = exc
            raise
        finally:
            self._session = None
            _close_handles(session.take_idle(end=True), propagating_error(propagating), log_raised=False)

    @final
    def hold[T](self, key: Hashable, opener: Callable[[], AbstractContextManager[T]]) -> AbstractContextManager[T]:
        """The handle `key` names, entered by the caller's `with`: outside a session, `opener()` itself; inside, the
        first `with` on `key` enters `opener()` and keeps its value, and every later one gets that value while the
        session keeps it, its own opener unused, so one key names one handle and one opener. A handle counts the `with`
        blocks open on it, so a nested `with` on one key never frees it early."""
        session = self._session
        return opener() if session is None else session.hold(key, opener)

    @final
    def attrs(self) -> Mapping[str, Scalar]:
        """The source's attributes (`_attrs`) as a read-only copy, keys exactly `str` and values exactly `str`, `int`,
        `float`, `bool` or `None`. An `OSError` or a library error while reading them, a lazy mapping's iteration
        included, and a key or value of another type are a `ReaderError` at the configured source, batch 0, row 0."""
        location = Location(self.source, 0, 0)
        with self._located(location, "cannot read the attributes"):
            copy = dict(self._attrs())
        for key, value in copy.items():
            if type(key) is not str:
                raise ReaderError(location, f"attribute key {key!r} is not a str (got {type(key).__name__})")
            if type(value) not in _SCALARS:
                raise ReaderError(
                    location, f"attribute {key!r} holds a {type(value).__name__}, not a str, int, float, bool or None"
                )
        return MappingProxyType(copy)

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

        A label the source does not list is a `ReaderError` raised by this call. Outside a session each call lists the
        source again, opens its own handles, released when the generator ends or is closed, and keeps nothing between
        calls: repeated calls, and a reader built from the same section in another process, give identical batches.
        Inside a session the listing and the handles are the session's. Errors are located through the reader's
        `location`, as in the stream, so one reader serves one read at a time for exact locations; inside a session a
        read started while another read of the reader is suspended is a `ValueError`.
        """
        if label not in self._listed():
            raise ReaderError(Location(self.source, 0, 0), f"no partition {label!r} in the source")
        return self._validated(self._iter_partition(label), label)

    def widened(self) -> frozenset[str]:
        """The contract columns whose stored integer dtype this reader widens to the contract's; declared, so the
        target's manifest records them, never silent. None by default. Answered without opening the source."""
        return frozenset()

    def converted(self) -> frozenset[str]:
        """The contract columns this reader casts from another stored dtype in a way that can change a value, float64 to
        float32, say; declared, so the target's manifest records them, never silent. None by default. Answered, as
        `widened` is, from the class, the options and the contract, never by opening the source, which need not exist
        when a configuration is checked."""
        return frozenset()

    @final
    def _listed(self) -> tuple[Partition, ...]:
        """The labels `_partitions` gives, in its order, listed once per session (cached there). No label, unless the
        class accepts an empty listing (`ACCEPTS_EMPTY_LISTING`), a label that is not a string, or a label listed twice
        is a `ReaderError` at the configured source, batch 0, row 0, as is an `OSError` or a library error raised while
        listing."""
        session = self._session
        if session is not None and session.listed is not None:
            return session.listed
        location = Location(self.source, 0, 0)
        with self._located(location, "cannot list the partitions"):
            labels = tuple(self._partitions())
        if not labels and type(self).ACCEPTS_EMPTY_LISTING is not True:  # the class alone: no property, no instance
            raise ReaderError(location, "no partition to read")
        seen: set[Partition] = set()
        for label in labels:
            if not isinstance(label, str):  # checked first: an unhashable label is refused here, located
                raise ReaderError(location, f"partition label {label!r} is not a string (got {type(label).__name__})")
            if label in seen:
                raise ReaderError(location, f"partition label {label!r} is listed twice")
            seen.add(label)
        if session is not None:
            session.listed = labels
        return labels

    @final
    @contextmanager
    def _located(self, location: Location, action: str) -> Iterator[None]:
        """An `OSError` or a library error raised inside as a `ReaderError` at `location`: `<action>: <error>`."""
        errors: tuple[type[Exception], ...] = (OSError, *self.LIBRARY_ERRORS)
        try:
            yield
        except errors as exc:
            raise ReaderError(location, f"{action}: {describe_error(exc)}") from exc

    @final
    def _validated(self, raw: Generator[Any, None, None], label: Partition | None) -> Generator[Batch, None, None]:
        """`raw`'s units converted, validated and stamped with `label`, or with the label `PartitionedReader._iter_raw`
        recorded for the unit when `label` is None; the location names the unit being read and counts batches and rows
        from each partition's start (`_begin_partition`), advanced after each batch.

        A contract without columns, an `attrs` resource's, has no row to read: refused before anything else, as a
        `ReaderError` at the configured source, batch 0, row 0. Inside a session a read started while another read of
        the reader is suspended is refused next, as a `ValueError`, leaving the suspended read untouched: the two would
        share the held handles' positions. Closing this generator closes `raw`; a failure of that close is raised, or
        attached to the exception propagating here, never replacing it."""
        if not self.columns:
            raise ReaderError(
                Location(self.source, 0, 0), "no column to read: a contract without columns serves the attributes only"
            )
        session = self._session
        if session is not None:
            session.start_read()
        try:
            self._begin_partition(FLAT_PARTITION if label is None else label)
            propagating: BaseException | None = None
            try:
                while True:
                    try:
                        item = next(raw, _EXHAUSTED)
                        if item is _EXHAUSTED:
                            return
                        arrays = self._to_arrays(item, self._location)
                    except self.LIBRARY_ERRORS as exc:
                        raise ReaderError(self._location, describe_error(exc)) from exc
                    batch = validate_batch(
                        arrays, self.columns, self._location, self._label if label is None else label
                    )
                    yield batch
                    first_row = self._location.first_row + batch.rows
                    self._location = replace(
                        self._location, batch=self._location.batch + 1, first_row=first_row, last_row=None, column=None
                    )
            except BaseException as exc:  # learned here, never through sys.exception(): a generator may see a caller's
                propagating = exc
                raise
            finally:
                try:
                    raw.close()
                except BaseException as failure:  # raised, or attached to the propagating exception, never replacing it
                    raise_or_attach(failure, propagating_error(propagating), "closing the read failed")
        finally:
            if session is not None:
                session.end_read()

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

    def _attrs(self) -> Mapping[str, Scalar]:
        """The source's attributes, read from metadata inside the `with` of their handle (outside a session a held
        handle closes at that `with`'s exit, so a mapping still reading from it fails): none by default."""
        return {}

    @final
    def _begin_partition(self, label: Partition) -> None:
        """The partition `label` is read from now on: the location restarts at the configured source, batch 0, row 0."""
        self._location = Location(self.source, 0, 0, partition=label)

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
            self._begin_partition(label)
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


class _Session:
    """A reader's session: the held handles by key in opening order, the listing, the read mark and the ended flag.

    The lock guards the table, the handles' counts, the flag and the mark, and nothing else: every open and close runs
    outside it, so an opener that holds another key cannot deadlock, and a thread stuck in an open or a close never
    holds up the session's end. One thread uses a session at a time, save a producer that outlived its join.
    """

    def __init__(self, retain: bool) -> None:
        self.retain = retain
        self.listed: tuple[Partition, ...] | None = None
        self._lock = threading.Lock()
        self._handles: dict[Hashable, _Held] = {}
        self._ended = False
        self._reading = False

    @contextmanager
    def hold[T](self, key: Hashable, opener: Callable[[], AbstractContextManager[T]]) -> Iterator[T]:
        """`Reader.hold` inside this session. A one-pass session closes its idle handles before it opens a key it does
        not hold; once the session has ended, a new `with` is `opener()`'s own and a handle in use is closed by its last
        `with`."""
        held = self._share(key)
        if held is None:
            if not self.retain:
                _close_handles(self.take_idle(end=False), None, log_raised=True)
            if self._has_ended():
                with opener() as value:
                    yield value
                return
            held = self._open(key, opener)
        propagating: BaseException | None = None
        try:
            yield held.value
        except BaseException as exc:
            propagating = exc
            raise
        finally:
            self._release(held, propagating_error(propagating))

    def take_idle(self, *, end: bool) -> list["_Held"]:
        """The idle handles, taken out of the table in opening order under the lock, for the caller to close outside
        it (`_close_handles`): none once the session has ended; with `end`, the session ends in the same step, so two
        sweeps never close one handle and no sweep follows the end."""
        with self._lock:
            if self._ended:
                return []
            self._ended = end
            idle = [held for held in self._handles.values() if held.users == 0]
            for held in idle:
                del self._handles[held.key]
            return idle

    def start_read(self) -> None:
        """The read mark set; a `ValueError` while another read holds it."""
        with self._lock:
            if self._reading:
                raise ValueError("a reader in a session serves one read at a time")
            self._reading = True

    def end_read(self) -> None:
        with self._lock:
            self._reading = False

    def _share(self, key: Hashable) -> "_Held | None":
        """The live handle `key` names, with one more `with` counted on it; None once the session has ended, or when
        `key` is not held."""
        with self._lock:
            held = None if self._ended else self._handles.get(key)
            if held is not None:
                held.users += 1
            return held

    def _has_ended(self) -> bool:
        with self._lock:
            return self._ended

    def _open(self, key: Hashable, opener: Callable[[], AbstractContextManager[Any]]) -> "_Held":
        """`opener()` entered outside the lock, then held under `key` with one `with` on it."""
        manager = opener()
        held = _Held(key, manager, manager.__enter__())
        with self._lock:
            self._handles[key] = held
        return held

    def _release(self, held: "_Held", propagating: BaseException | None) -> None:
        """One `with` on `held` exited; once the session has ended, its last `with` closes it."""
        with self._lock:
            held.users -= 1
            late = self._ended and held.users == 0
            if late:
                del self._handles[held.key]
        if late:
            _close_handles([held], propagating, log_raised=True)


@dataclass
class _Held:
    """A held handle: its key, its context manager and the value it entered with, and the `with` blocks open on it."""

    key: Hashable
    manager: AbstractContextManager[Any]
    value: Any
    users: int = 1


def _close_handles(handles: Sequence[_Held], propagating: BaseException | None, *, log_raised: bool) -> None:
    """Close `handles` in reverse order of opening, for a session's end, a one-pass sweep and a late `with`'s exit.

    The conventions' third and fourth patterns together, as the prefetcher closes its source: each failure gets the
    note "closing <key> failed"; without a propagating exception the first is raised once the rest are closed, the
    later ones attached to it, else each is attached to `propagating` and logged at ERROR. `log_raised` logs the raised
    failure at ERROR first, where its receiver may be gone: a sweep in a producer thread whose error a stream abandoned
    at its join never reads, a late `with`'s exit.
    """
    failures: list[tuple[str, BaseException]] = []
    for held in reversed(handles):
        try:
            held.manager.__exit__(None, None, None)
        except BaseException as failure:  # raised or attached below, never dropped
            message = f"closing {held.key} failed"
            failure.add_note(message)
            failures.append((message, failure))
    if not failures:
        return
    (message, first), *later = failures
    target = first if propagating is None else propagating
    for note, attached in later if propagating is None else failures:
        attach(attached, target, note)
    if propagating is None:
        if log_raised:
            logger.error("%s: %r", message, first)
        raise first
