"""A project task over named resources through the public API only (`basins.py`, and `stations.py` for its consumer):
`run_task` with its five access modes, its keys, manifests, a declared conversion included, and upstreams;
all-or-nothing publication with every held handle closed once; one listing and one open per file, a file of several
partitions and the built-in readers included, the latter across threads; pulled partitions; a source that lists no
partition; labels, located errors and the refusals a project meets."""

import collections
import copy
import gzip
import json
import logging
import pathlib
import shutil
import threading
import warnings
from collections.abc import Callable, Collection, Generator, Iterator, Mapping, Sequence
from functools import cached_property, partial
from pathlib import Path, PurePath
from typing import Annotated, Any, ClassVar, Literal, NamedTuple, Self

import basins
import h5py
import numpy as np
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.json as pajson
import pyarrow.parquet as pq
import pytest
import uproot
import yaml
from basins import (
    CATALOGUE,
    GAUGES,
    READINGS,
    STATION,
    SUMMARY,
    TASK,
    BasinsConsumer,
    BasinsReader,
    BasinsSection,
    BasinsWorkflow,
    run_basins,
    run_from_files,
    write_archive,
)
from helpers import FORMATS, REPO_ROOT, one_second_later
from numpy.typing import NDArray
from pydantic import ConfigDict, Field, RootModel, TypeAdapter, ValidationError, field_validator, model_validator
from pydantic.alias_generators import to_camel
from stations import StationsConsumer
from test_readers import COLUMNS as MIXED_COLUMNS
from test_readers import OPTIONS, mixed, write, write_parquet_parts
from test_readers import reader as builtin_reader

from dare import (
    FLAT_PARTITION,
    AccessMode,
    Batch,
    Column,
    ConfigError,
    Consumer,
    ContractError,
    DatasetSection,
    Dtype,
    Frozen,
    Location,
    LoggingSection,
    Manifest,
    OutputsSection,
    Partition,
    PartitionedReader,
    Reader,
    ReaderError,
    Resource,
    Resources,
    Role,
    Scalar,
    StreamSection,
    TargetError,
    build_reader,
    load_config,
    produce,
    read_manifest,
    register_reader,
    require_columns,
    run_task,
    target_dir,
)

BATCH_ROWS = 3
BOUND_S = 10.0  # the longest a call that could wait on a session's end may take before the test fails
SUFFIX = ".npz"
DAY = np.datetime64("2026-03-01", "D")
TEXT = np.dtypes.StringDType()
LABELS = ["north", "south"]
RULES = ({"family": "flatline", "columns": ["low", "high"]}, {"family": "ordering", "time": "day"})
READINGS_COLUMNS = (
    Column(name="day", dtype=Dtype.INT64, role=Role.TIME, unit="D"),
    Column(name="gauge", dtype=Dtype.INT64, role=Role.KEY),
    Column(name="low", dtype=Dtype.FLOAT32, role=Role.VALUE),
    Column(name="high", dtype=Dtype.FLOAT32, role=Role.VALUE),
    Column(name="quality", dtype=Dtype.STRING, role=Role.VALUE),
)
GAUGES_COLUMNS = (
    Column(name="gauge", dtype=Dtype.INT64, role=Role.KEY),
    Column(name="offset", dtype=Dtype.FLOAT32, role=Role.VALUE),
)
CATALOGUE_COLUMNS = (
    Column(name="name", dtype=Dtype.STRING, role=Role.VALUE),
    Column(name="area", dtype=Dtype.FLOAT64, role=Role.VALUE),
)
STATION_COLUMNS = (Column(name="area", dtype=Dtype.FLOAT64, role=Role.VALUE),)
ATTRIBUTES: dict[str, Scalar] = {"operator": "synthetic", "elevation": 120, "active": True, "ratio": 0.5, "note": None}
READINGS_DATA: dict[Partition, dict[str, NDArray[Any]]] = {
    "north": {
        "day": DAY + np.array([0, 1, 2, 3, 3, 4, 6]),
        "gauge": np.array([1, 2, 1, 2, 1, 2, 1]),
        "low": np.array([1.0, 2.0, 3.5, 1.0, 2.0, 0.5, 4.0], dtype=np.float32),
        "high": np.array([2.0, 3.0, 3.5, 2.5, 2.5, 1.0, 5.0], dtype=np.float32),
        "quality": np.array(["good", "fair", "", "poor", "good", "very good", "good"]),
    },
    "south": {
        "day": DAY + np.arange(4),
        "gauge": np.array([7, 7, 8, 8]),
        "low": np.array([0.0, 1.0, 2.0, 3.0], dtype=np.float32),
        "high": np.array([1.0, 2.0, 3.0, 4.0], dtype=np.float32),
        "quality": np.array(["a", "bb", "ccc", "dddd"]),
    },
}
SURVIVORS = {"north": [0, 1, 3, 5, 6], "south": [0, 1, 2, 3]}  # north's row 2 is a flatline, its row 4 a repeated day
GAUGES_DATA: dict[Partition, dict[str, NDArray[Any]]] = {
    "east": {"gauge": np.array([], dtype=np.int64), "offset": np.array([], dtype=np.float32)},
    "north": {"gauge": np.array([1, 2]), "offset": np.array([0.5, -0.5], dtype=np.float32)},
    "south": {"gauge": np.array([7, 8]), "offset": np.array([1.0, 2.0], dtype=np.float32)},
}
CATALOGUE_DATA = {FLAT_PARTITION: {"name": np.array(["north", "south", "east"]), "area": np.array([1.5, 2.25, 0.75])}}
STATION_DATA = {FLAT_PARTITION: {"area": np.array([1.0])}}
BUILTIN_CASES = [*((fmt, {}) for fmt in FORMATS), ("npy", {"memory_map": True}), ("arrow", {"memory_map": True})]
ENTRY_POINTS: dict[str, list[tuple[object, str]]] = {  # what each built-in opens its files with
    "hdf5": [(h5py, "File")],
    "parquet": [(pq, "ParquetFile")],
    "arrow": [(pa, "OSFile"), (pa, "memory_map")],
    "root": [(uproot, "open")],
    "npy": [(pathlib.Path, "open")],
    "csv": [(pa, "input_stream")],
    "jsonl": [(pa, "input_stream")],
}
PATHLESS: list[tuple[object, str]] = [(pacsv, "open_csv"), (pajson, "open_json"), (np, "load"), (np, "memmap")]


class ConsumerFailure(Exception):
    pass


class CloseFailure(Exception):
    pass


class Ledger:
    """What the counted readers did in one test, and the faults the test sets up: every handle they opened, with how
    many others were open at that moment, their listings per source, a close failing per file, the rows per unit (0: one
    unit per partition), a unit failing to read or breaking the contract (by file, label and index; the label None and
    index 0 for the attributes), a failure of the conversion and of a reader's own cleanup, the attributes a files
    reader returns, and one pause."""

    def __init__(self) -> None:
        self.handles: list[Handle] = []
        self.opened_beside: list[int] = []
        self.listings: collections.Counter[str] = collections.Counter()
        self.close_errors: dict[Path, BaseException] = {}
        self.unit_rows = 0
        self.failing: dict[tuple[Path, Partition | None, int], Exception] = {}
        self.bad: set[tuple[Path, Partition, int]] = set()
        self.convert_error: Exception | None = None
        self.cleanup_errors: dict[Path, BaseException] = {}
        self.attributes: Callable[[], Mapping[str, Any]] = dict
        self.paused: tuple[str, Path] | None = None  # where a reader waits for `release`, once: read, open or close
        self.blocked = threading.Event()
        self.release = threading.Event()

    def pause(self, where: str, path: Path) -> None:
        if self.paused == (where, path):
            self.paused = None
            self.blocked.set()
            self.release.wait(BOUND_S)

    def check(self, path: Path, label: Partition | None, index: int) -> None:
        error = self.failing.get((path, label, index))
        if error is not None:
            raise error

    def units(self, path: Path, label: Partition, arrays: Mapping[str, NDArray[Any]]) -> Iterator[dict[str, Any]]:
        """`arrays` cut into units of `unit_rows` rows, none for a partition of no rows, each checked against the
        faults first."""
        rows = len(next(iter(arrays.values())))
        step = self.unit_rows or max(rows, 1)
        for index, start in enumerate(range(0, rows, step)):
            self.pause("read", path)
            self.check(path, label, index)
            unit = {name: array[start : start + step] for name, array in arrays.items()}
            if (path, label, index) in self.bad:
                first = next(iter(unit))
                unit[first] = np.zeros(len(unit[first]), dtype=np.int8)
            yield unit

    def open_now(self, paths: Collection[Path] | None = None) -> int:
        """The handles of `paths`, of every file by default, opened and not yet closed."""
        return sum(handle.closes == 0 for handle in self.handles if paths is None or handle.path in paths)


LEDGER = Ledger()


class Handle:
    """An archive a counted reader holds: opened at entry and closed at exit, each event with its thread; a close the
    ledger fails raises once the archive is closed, and one it pauses waits for the release first."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.events: list[tuple[str, str]] = []
        self._archive: Any = None
        LEDGER.handles.append(self)

    @property
    def closes(self) -> int:
        return sum(event == "close" for event, _ in self.events)

    def __enter__(self) -> Any:
        LEDGER.opened_beside.append(LEDGER.open_now() - 1)  # itself not counted
        self.events.append(("open", threading.current_thread().name))
        self._archive = np.load(self.path)
        return self._archive

    def __exit__(self, *exc: object) -> None:
        LEDGER.pause("close", self.path)
        self._archive.close()
        self.events.append(("close", threading.current_thread().name))
        error = LEDGER.close_errors.get(self.path)
        if error is not None:
            raise error


def open_handle(path: Path) -> Handle:
    """The counted readers' opener."""
    LEDGER.pause("open", path)
    return Handle(path)


@register_reader
class CountedReader(BasinsReader):
    """The sample's reader with its archive held through a counted `Handle` and held while the units are yielded, its
    listings counted, and the ledger's units and faults."""

    name = "basins-counted"

    def _partitions(self) -> tuple[Partition, ...]:
        LEDGER.listings[self.source] += 1
        return super()._partitions()

    def _iter_partition(self, label: Partition) -> Generator[dict[str, NDArray[Any]], None, None]:
        path = self._file()
        with self._archive():  # the sample's own `with` on the same key nests inside: one handle in a session
            for arrays in super()._iter_partition(label):
                yield from LEDGER.units(path, label, arrays)

    def _attrs(self) -> Mapping[str, Scalar]:
        LEDGER.check(self._file(), None, 0)
        return super()._attrs()

    def _archive(self) -> Any:
        path = self._file()
        return self.hold(path, partial(open_handle, path))


@register_reader
class FilesReader(PartitionedReader):
    """One archive per partition in the source directory, members named by column, labelled by the file stem: each
    held through a counted `Handle` while its units are yielded, with the ledger's faults and attributes."""

    name = "basins-files"
    LIBRARY_ERRORS = BasinsReader.LIBRARY_ERRORS

    def _find(self) -> list[Path]:
        directory = Path(self.source)
        return sorted(directory.glob(f"*{SUFFIX}")) if directory.is_dir() else []

    def _partitions(self) -> tuple[Partition, ...]:
        LEDGER.listings[self.source] += 1
        return tuple(path.stem for path in self.resolve())

    def _iter_partition(self, label: Partition) -> Generator[dict[str, NDArray[Any]], None, None]:
        path = Path(self.source) / f"{label}{SUFFIX}"
        self._begin_file(path)
        try:
            with self.hold(path, partial(open_handle, path)) as archive:
                require_columns(archive.files, self.columns, self.location)
                yield from LEDGER.units(path, label, {name: archive[name] for name in self.names})
        finally:
            error = LEDGER.cleanup_errors.pop(path, None)
            if error is not None:
                raise error

    def _to_arrays(self, item: Any, location: Location) -> Mapping[str, NDArray[Any]]:
        if LEDGER.convert_error is not None:
            raise LEDGER.convert_error
        return super()._to_arrays(item, location)

    def _attrs(self) -> Mapping[str, Scalar]:
        return LEDGER.attributes()


@pytest.fixture(autouse=True)
def ledger(monkeypatch: pytest.MonkeyPatch) -> Ledger:
    """A fresh ledger for every test."""
    fresh = Ledger()
    monkeypatch.setattr(f"{__name__}.LEDGER", fresh)
    return fresh


class Sources(NamedTuple):
    readings: Path
    gauges: Path
    catalogue: Path
    station: Path


@pytest.fixture
def sources(tmp_path: Path) -> Sources:
    """The four resources' archives, each in a file of its own."""
    directory = tmp_path / "sources"
    return Sources(
        write_archive(directory / "readings.npz", READINGS_DATA),
        write_archive(directory / "gauges.npz", GAUGES_DATA),
        write_archive(directory / "catalogue.npz", CATALOGUE_DATA),
        write_archive(directory / "station.npz", STATION_DATA, **ATTRIBUTES),
    )


def bundle(sources: Sources, reader: str = "basins", rules: tuple[dict[str, Any], ...] = RULES) -> dict[str, Resource]:
    """The sample's four resources over `sources`, each of its own contract, read by `reader`."""
    return {
        READINGS: resource(reader, sources.readings, READINGS_COLUMNS, AccessMode.STREAM, rules),
        GAUGES: resource(reader, sources.gauges, GAUGES_COLUMNS, AccessMode.LOOKUP),
        CATALOGUE: resource(reader, sources.catalogue, CATALOGUE_COLUMNS, AccessMode.TABLE),
        STATION: resource(reader, sources.station, STATION_COLUMNS, AccessMode.ATTRS),
    }


def resource(
    reader: str,
    source: Path,
    columns: tuple[Column, ...],
    access: AccessMode,
    rules: tuple[dict[str, Any], ...] = (),
) -> Resource:
    return Resource(reader=reader, source=str(source), columns=columns, access=access, rules=rules)


def workflow(inputs: Mapping[str, Resource], out: Path, prefetch: int = 0, scale: float = 2.0) -> BasinsWorkflow:
    """The sample's root built in code."""
    return BasinsWorkflow(
        inputs=dict(inputs),
        stream=StreamSection(batch_rows=BATCH_ROWS, prefetch_batches=prefetch),
        outputs=OutputsSection(root=str(out)),
        basins=BasinsSection(scale=scale),
    )


def replaced(root: BasinsWorkflow, name: str, **update: Any) -> BasinsWorkflow:
    """`root` with the resource `name` updated."""
    return root.model_copy(update={"inputs": {**root.inputs, name: root.inputs[name].model_copy(update=update)}})


def run(
    root: BasinsWorkflow,
    consumer: Consumer,
    *,
    task: str = TASK,
    sections: Mapping[str, Frozen] | None = None,
    upstream: Path | Mapping[str, Path] | None = None,
) -> Manifest:
    """`run_task` over `root`'s resources with any consumer (the sample's runner takes its own)."""
    return run_task(
        task=task,
        root=Path(root.outputs.root),
        inputs=root.inputs,
        stream=root.stream,
        sections={basins.SECTION: root.basins} if sections is None else sections,
        consumer=consumer,
        upstream=upstream,
    )


def as_contract(arrays: Mapping[str, NDArray[Any]]) -> dict[str, NDArray[Any]]:
    """Stored arrays as the contract reads them: text as NumPy strings, days as int64 days."""
    read_as: dict[str, np.dtype[Any]] = {"U": TEXT, "M": np.dtype(np.int64)}  # by stored kind; others as stored
    return {name: array.astype(read_as.get(array.dtype.kind, array.dtype)) for name, array in arrays.items()}


def survivors(label: Partition) -> dict[str, NDArray[Any]]:
    return {name: array[SURVIVORS[label]] for name, array in as_contract(READINGS_DATA[label]).items()}


def assert_batch(batch: Batch | None, wanted: Mapping[str, NDArray[Any]], label: Partition) -> None:
    """The batch holds exactly `wanted`, dtypes included (strings compared by value), stamped `label`."""
    assert batch is not None
    assert batch.partition == label
    assert list(batch) == list(wanted)
    for name, array in wanted.items():
        assert batch[name].dtype == array.dtype, name
        assert np.array_equal(batch[name], array, equal_nan=array.dtype.kind == "f"), name


def assert_same_batches(found: list[Batch], expected: list[Batch]) -> None:
    assert len(found) == len(expected)
    for one, other in zip(found, expected, strict=True):
        assert_batch(one, dict(other), other.partition)


def joined(batches: list[Batch], label: Partition) -> Batch:
    """The batches of partition `label` concatenated, in order."""
    parts = [batch for batch in batches if batch.partition == label]
    return Batch({name: np.concatenate([part[name] for part in parts]) for name in parts[0]}, label)


def published(out: Path, task: str = TASK) -> list[str]:
    """Every entry of the task's directory under the outputs root: targets and temporary siblings alike."""
    directory = out / task
    return sorted(path.name for path in directory.iterdir()) if directory.exists() else []


def closed_once(ledger: Ledger) -> bool:
    return bool(ledger.handles) and all(handle.closes == 1 for handle in ledger.handles)


def errors(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [record.getMessage() for record in caplog.records if record.levelno == logging.ERROR]


def bounded[T](call: Callable[[], T], name: str | None = None) -> T:
    """`call()` in a daemon thread, called `name` when given, joined within `BOUND_S`: its result, or its exception
    raised here. A call still running at the bound, such as a session's end that waits, fails the test instead of
    hanging the suite."""
    results: list[T] = []
    raised: list[BaseException] = []

    def target() -> None:
        try:
            results.append(call())
        except BaseException as exc:  # handed to the calling test, which asserts on it
            raised.append(exc)

    thread = threading.Thread(target=target, name=name, daemon=True)
    thread.start()
    thread.join(BOUND_S)
    assert results or raised, "the call did not end within the bound"
    if raised:
        raise raised[0]
    return results[0]


def join_producers() -> None:
    for thread in threading.enumerate():
        if thread.name == "dare-producer":
            thread.join(BOUND_S)
            assert not thread.is_alive()


def gauge_rows(rows: int, start: int = 0) -> dict[str, NDArray[Any]]:
    return {"gauge": np.arange(start, start + rows), "offset": np.arange(rows, dtype=np.float32) / 2}


def write_files(directory: Path, partitions: Mapping[Partition, Mapping[str, NDArray[Any]]]) -> Path:
    """One archive per partition in `directory`, members named by column: a files reader's source."""
    directory.mkdir(parents=True)
    for label, arrays in partitions.items():
        np.savez(directory / f"{label}{SUFFIX}", allow_pickle=False, **arrays)
    return directory


def write_one_archive(directory: Path, partitions: Mapping[Partition, Mapping[str, NDArray[Any]]]) -> Path:
    """Every partition in one archive in `directory`: a counted reader's source of several partitions."""
    return write_archive(directory / f"archive{SUFFIX}", partitions)


def files_reader(directory: Path) -> Reader:
    return build_reader(
        DatasetSection(reader="basins-files", source=str(directory), columns=GAUGES_COLUMNS), BATCH_ROWS
    )


def counted_reader(path: Path, columns: tuple[Column, ...] = READINGS_COLUMNS) -> Reader:
    return build_reader(DatasetSection(reader="basins-counted", source=str(path), columns=columns), BATCH_ROWS)


class Recorder:
    """A `ResourceConsumer` keeping what it receives: every batch, the `gauges` lookup made at each partition's first
    batch while the stream runs, and in `finish` the listing, every listed partition looked up again, the catalogue
    table and the station's attributes. `failing` names the step that raises `error` instead (`consume` its second)."""

    def __init__(self, failing: str | None = None) -> None:
        self.failing = failing
        self.error = ConsumerFailure(f"cannot go on at {failing}")
        self.begun: list[Path] = []
        self.batches: list[Batch] = []
        self.during: dict[Partition, Batch] = {}
        self.after: dict[Partition, Batch] = {}
        self.listed: tuple[Partition, ...] = ()
        self.table: Batch | None = None
        self.attrs: Mapping[str, Scalar] = {}
        self._resources: Resources | None = None

    def begin(self, directory: Path, resources: Resources) -> None:
        self._fail("begin")
        self.begun.append(directory)
        self._resources = resources

    def consume(self, directory: Path, batch: Batch) -> None:
        if self.batches:
            self._fail("consume")
        if batch.partition not in self.during:
            self.during[batch.partition] = self.resources.lookup(GAUGES, batch.partition)
        self.batches.append(batch)

    def finish(self, directory: Path) -> int:
        self._fail("finish")
        self.listed = self.resources.partitions(GAUGES)
        self.after = {label: self.resources.lookup(GAUGES, label) for label in self.listed}
        self.table = self.resources.table(CATALOGUE)
        self.attrs = self.resources.attrs(STATION)
        return sum(batch.rows for batch in self.batches)

    @property
    def resources(self) -> Resources:
        assert self._resources is not None
        return self._resources

    def _fail(self, step: str) -> None:
        if self.failing == step:
            raise self.error


class Collector:
    """A plain consumer of today's two methods: keeps the batches, writes nothing."""

    def __init__(self) -> None:
        self.batches: list[Batch] = []

    def consume(self, directory: Path, batch: Batch) -> None:
        self.batches.append(batch)

    def finish(self, directory: Path) -> int:
        return sum(batch.rows for batch in self.batches)


class Watcher(Collector):
    """A plain consumer that also records, per batch, whether a producer thread is running."""

    def __init__(self) -> None:
        super().__init__()
        self.producers: list[bool] = []

    def consume(self, directory: Path, batch: Batch) -> None:
        self.producers.append(any(thread.name == "dare-producer" for thread in threading.enumerate()))
        super().consume(directory, batch)


class Asker(Collector):
    """A consumer asking `call` of the task's resources in `begin`."""

    def __init__(self, call: Callable[[Resources], object]) -> None:
        super().__init__()
        self.call = call

    def begin(self, directory: Path, resources: Resources) -> None:
        self.call(resources)


# --- the run: values, keys, manifests, upstreams ---


@pytest.mark.parametrize("prefetch", [0, 2])
def test_four_resources_reach_the_consumer(tmp_path: Path, sources: Sources, prefetch: int) -> None:
    out = tmp_path / "out"
    recorder = Recorder()
    manifest = run(workflow(bundle(sources), out, prefetch), recorder)
    target = target_dir(out, TASK, manifest.key)
    (directory,) = recorder.begun
    assert directory.parent == target.parent and directory.name.startswith(f"{target.name}.tmp-")
    for label in LABELS:
        assert_batch(joined(recorder.batches, label), survivors(label), label)
        assert_batch(recorder.during[label], as_contract(GAUGES_DATA[label]), label)
    assert recorder.listed == ("east", "north", "south")
    for label in recorder.listed:
        assert_batch(recorder.after[label], as_contract(GAUGES_DATA[label]), label)
    assert_batch(recorder.table, as_contract(CATALOGUE_DATA[FLAT_PARTITION]), FLAT_PARTITION)
    assert recorder.attrs == ATTRIBUTES
    assert manifest.partitions == LABELS
    assert manifest.rows_in == 11 and manifest.rows_out == 9
    assert published(out) == [target.name]
    report = json.loads((target / "report.json").read_text(encoding="utf-8"))
    drops = {"flatline.low+high": 1, "ordering.day.duplicate": 1, "ordering.day.out_of_order": 0}
    assert report["drops"] == report["partitions"]["north"]["drops"] == drops
    assert report["partitions"]["south"] == {"rows_in": 4, "rows_out": 4, "drops": dict.fromkeys(drops, 0), "fills": {}}


def test_partitions_without_units_read_as_empty_batches(tmp_path: Path, sources: Sources) -> None:
    empty = write_archive(
        tmp_path / "empty.npz", {FLAT_PARTITION: {"name": np.array([], dtype=str), "area": np.zeros(0)}}
    )
    inputs = bundle(sources)
    inputs[GAUGES] = inputs[GAUGES].model_copy(update={"reader": "basins-counted"})  # no unit for a partition of 0 rows
    inputs[CATALOGUE] = resource("basins-counted", empty, CATALOGUE_COLUMNS, AccessMode.TABLE)
    recorder = Recorder()
    run(workflow(inputs, tmp_path / "out"), recorder)
    assert_batch(
        recorder.after["east"], {column.name: np.empty(0, column.numpy_dtype) for column in GAUGES_COLUMNS}, "east"
    )
    assert_batch(
        recorder.table, {column.name: np.empty(0, column.numpy_dtype) for column in CATALOGUE_COLUMNS}, FLAT_PARTITION
    )


def test_manifest_names_every_resource(tmp_path: Path, sources: Sources) -> None:
    manifest = run(workflow(bundle(sources), tmp_path / "out"), Recorder())
    assert read_manifest(target_dir(tmp_path / "out", TASK, manifest.key)) == manifest
    assert manifest.resources == {
        name: {"access": access, "inputs": [str(path.resolve())], "widened": []}
        for name, access, path in (
            (READINGS, "stream", sources.readings),
            (GAUGES, "lookup", sources.gauges),
            (CATALOGUE, "table", sources.catalogue),
            (STATION, "attrs", sources.station),
        )
    }
    assert [entry["path"] for entry in manifest.inputs] == [str(path.resolve()) for path in sorted(sources)]
    assert set(manifest.sections) == {"stream", READINGS, GAUGES, CATALOGUE, STATION, basins.SECTION}
    assert manifest.sections[READINGS]["rules"] == [dict(rule) for rule in RULES]
    assert manifest.sections[GAUGES]["access"] == "lookup"


# Quoted by the guides; `test_guides.py` checks the quote.
@register_reader
class DoublesReader(BasinsReader):
    """The sample's reader over an archive that stores each float32 column of the contract as float64."""

    name = "basins-doubles"

    def converted(self) -> frozenset[str]:
        return frozenset(column.name for column in self.columns if column.dtype is Dtype.FLOAT32)

    def _iter_partition(self, label: Partition) -> Generator[dict[str, NDArray[Any]], None, None]:
        for arrays in super()._iter_partition(label):
            yield arrays | {name: arrays[name].astype(np.float32) for name in self.converted()}


@pytest.mark.parametrize(
    ("name", "data", "converted", "holders"),
    [
        (READINGS, READINGS_DATA, ["high", "low"], ["manifest", READINGS]),
        (GAUGES, GAUGES_DATA, ["offset"], [GAUGES]),
    ],
    ids=["driving", "beside"],
)
def test_a_declared_conversion_is_recorded(
    tmp_path: Path,
    sources: Sources,
    monkeypatch: pytest.MonkeyPatch,
    name: str,
    data: dict[Partition, dict[str, NDArray[Any]]],
    converted: list[str],
    holders: list[str],
) -> None:
    """The resource's record lists the columns, the manifest too when that resource drives the task, and nothing else
    has the field. No key reads the declaration: the same reader without it reuses the target, manifest included."""
    singles = np.dtype(np.float32)
    stored = {
        label: {key: array.astype(np.float64) if array.dtype == singles else array for key, array in arrays.items()}
        for label, arrays in data.items()
    }
    source = write_archive(tmp_path / "doubles.npz", stored)
    out = tmp_path / "out"
    root = replaced(workflow(bundle(sources), out), name, reader="basins-doubles", source=str(source))
    built = run(root, Recorder())
    written = json.loads((target_dir(out, TASK, built.key) / "manifest.json").read_text(encoding="utf-8"))
    records = {"manifest": written, **written["resources"]}
    recorded = {holder: record["converted"] for holder, record in records.items() if "converted" in record}
    assert recorded == dict.fromkeys(holders, converted)
    monkeypatch.setattr(DoublesReader, "converted", Reader.converted)
    reused = run(root, Recorder())
    assert reused == built and not reused.built


def test_every_resource_and_file_enters_the_key(tmp_path: Path, sources: Sources) -> None:
    root = workflow(bundle(sources), tmp_path / "out")
    first = run(root, Recorder())
    again = Recorder()
    assert run(root, again) == first  # the same inputs find the published target
    assert again.begun == [] and again.batches == []
    keys = [first.key]
    for name in (READINGS, GAUGES, CATALOGUE, STATION):
        columns = root.inputs[name].columns
        relabelled = (*columns[:-1], columns[-1].model_copy(update={"unit": "changed"}))
        keys.append(run(replaced(root, name, columns=relabelled), Recorder()).key)
    keys.append(run(replaced(root, READINGS, rules=RULES[:1]), Recorder()).key)
    for path in sources:  # each file only its own resource reads, the attributes' included
        one_second_later(path)
        keys.append(run(root, Recorder()).key)
    assert len(set(keys)) == len(keys) == 10


def test_the_order_a_bundle_is_written_in_changes_nothing(tmp_path: Path, sources: Sources) -> None:
    inputs = bundle(sources)
    first = run(workflow(inputs, tmp_path / "out"), Recorder())
    again = Recorder()
    assert run(workflow(dict(reversed(list(inputs.items()))), tmp_path / "out"), again).key == first.key
    assert again.batches == []


class Copier(Recorder):
    """Writes the cleaned stream into the target as one archive, `copy.npz`, in the sample's member layout."""

    def finish(self, directory: Path) -> int:
        rows = super().finish(directory)
        partitions = {label: dict(joined(self.batches, label)) for label in LABELS}
        for arrays in partitions.values():
            arrays["day"] = arrays["day"].astype("datetime64[D]")
            arrays["quality"] = np.array(arrays["quality"].tolist(), dtype=np.str_)
        write_archive(directory / "copy.npz", partitions)
        return rows


def downstream(upstream: Path, out: Path) -> BasinsWorkflow:
    """A second task over resources inside the target `upstream`: its copy, streamed and looked up."""
    copy = upstream / "copy.npz"
    inputs = {
        READINGS: resource("basins", copy, READINGS_COLUMNS, AccessMode.STREAM),
        "copies": resource("basins", copy, READINGS_COLUMNS[:1], AccessMode.LOOKUP),
    }
    return workflow(inputs, out)


def test_second_task_reads_the_first_target(tmp_path: Path, sources: Sources) -> None:
    # The upstream is moved to one fixed path, so the second task's resources stay the same and only the upstream key
    # it links to differs between its two runs.
    out = tmp_path / "out"
    root = workflow(bundle(sources), out)
    fixed = tmp_path / "upstream"
    keys = []
    for scale in (2.0, 3.0):
        first = run(root.model_copy(update={"basins": BasinsSection(scale=scale)}), Copier())
        shutil.rmtree(fixed, ignore_errors=True)
        target_dir(out, TASK, first.key).rename(fixed)
        collector = Collector()
        second = run(downstream(fixed, out), collector, task="copy", upstream=fixed)
        assert second.upstream_key == first.key
        assert [batch.partition for batch in collector.batches] == ["north", "north", "south", "south"]
        assert_batch(joined(collector.batches, "north"), survivors("north"), "north")
        keys.append(second.key)
    assert keys[0] != keys[1]


def test_a_resource_outside_the_upstream_is_refused(tmp_path: Path, sources: Sources) -> None:
    out = tmp_path / "out"
    upstream = target_dir(out, TASK, run(workflow(bundle(sources), out), Copier()).key)
    root = downstream(upstream, out)
    inputs = {**root.inputs, "outside": resource("basins", sources.gauges, GAUGES_COLUMNS, AccessMode.LOOKUP)}
    with pytest.raises(ValueError, match="gauges.npz lies outside the upstream target"):
        run(root.model_copy(update={"inputs": inputs}), Collector(), task="copy", upstream=upstream)
    assert published(out, "copy") == []


def test_a_file_two_resources_read_enters_once(
    tmp_path: Path, sources: Sources, monkeypatch: pytest.MonkeyPatch
) -> None:
    shared = write_archive(sources.catalogue, CATALOGUE_DATA, **ATTRIBUTES)
    monkeypatch.chdir(shared.parent)
    inputs = bundle(sources)
    inputs[STATION] = resource(
        "basins", Path(shared.name), STATION_COLUMNS, AccessMode.ATTRS
    )  # relative, the other not
    recorder = Recorder()
    manifest = run(workflow(inputs, tmp_path / "out"), recorder)
    resolved = str(shared.resolve())
    assert [entry["path"] for entry in manifest.inputs].count(resolved) == 1
    assert len(manifest.inputs) == 3
    assert manifest.resources[CATALOGUE]["inputs"] == manifest.resources[STATION]["inputs"] == [resolved]
    assert recorder.attrs == ATTRIBUTES


class Toucher(Recorder):
    """Moves `path`'s modification time at its first batch, while the stream still reads."""

    def __init__(self, path: Path) -> None:
        super().__init__()
        self.path = path

    def consume(self, directory: Path, batch: Batch) -> None:
        if not self.batches:
            one_second_later(self.path)
        super().consume(directory, batch)


@pytest.mark.parametrize("prefetch", [0, 2])
def test_a_lookup_file_changed_during_the_stream_fails_the_build(
    tmp_path: Path, sources: Sources, prefetch: int
) -> None:
    out = tmp_path / "out"
    with pytest.raises(ReaderError, match="the input changed during the run") as caught:
        run(workflow(bundle(sources), out, prefetch), Toucher(sources.gauges))
    assert caught.value.location.source == str(sources.gauges.resolve())
    assert published(out) == []


def test_a_rule_free_resource_over_the_streamed_file_keeps_every_row(tmp_path: Path, sources: Sources) -> None:
    inputs = bundle(sources)
    inputs["raw"] = resource("basins", sources.readings, READINGS_COLUMNS, AccessMode.LOOKUP)
    seen: list[Batch] = []
    asker = Asker(lambda resources: seen.extend(resources.lookup("raw", label) for label in LABELS))
    run(workflow(inputs, tmp_path / "out"), asker)
    for batch, label in zip(seen, LABELS, strict=True):
        assert_batch(batch, as_contract(READINGS_DATA[label]), label)
    for label in LABELS:
        assert_batch(joined(asker.batches, label), survivors(label), label)


def test_a_plain_consumer_runs_through_run_task(tmp_path: Path, sources: Sources) -> None:
    collector = Collector()
    manifest = run(workflow(bundle(sources), tmp_path / "out"), collector)
    assert manifest.rows_out == sum(batch.rows for batch in collector.batches) == 9


def base_config(sources: Sources, out: Path) -> dict[str, Any]:
    """The sample's root as a configuration file holds it."""
    inputs = {name: item.model_dump(mode="json", exclude_defaults=True) for name, item in bundle(sources).items()}
    return {
        "inputs": inputs,
        "stream": {"batch_rows": BATCH_ROWS, "prefetch_batches": 0},
        "outputs": {"root": str(out)},
        "basins": {"scale": 1.0},
    }


def write_yaml(path: Path, data: Mapping[str, Any]) -> Path:
    path.write_text(yaml.safe_dump(dict(data)), encoding="utf-8")
    return path


def test_file_form_runs_the_sample(tmp_path: Path, sources: Sources) -> None:
    out = tmp_path / "out"
    config = write_yaml(tmp_path / "base.yaml", base_config(sources, out))
    overlay = write_yaml(tmp_path / "overlay.yaml", {"stream": {"prefetch_batches": 2}})
    manifest = run_from_files(config, [overlay], ["basins.scale=2.0"])
    assert manifest.sections[basins.SECTION] == {"scale": 2.0}
    target = target_dir(out, TASK, manifest.key)
    names = ["manifest.json", "north.npz", "report.json", "south.npz", SUMMARY]
    assert sorted(path.name for path in target.iterdir()) == names
    summary = json.loads((target / SUMMARY).read_text(encoding="utf-8"))
    assert summary == {"basins": ["north", "south", "east"], "gauges": {"east": 0}, "rows": 9, "station": ATTRIBUTES}
    with np.load(target / "north.npz") as archive:
        stored = {name: archive[name] for name in archive.files}
    north = {name: array[SURVIVORS["north"]] for name, array in READINGS_DATA["north"].items()}
    offsets = {1: 0.5, 2: -0.5}
    shift = np.array([offsets[gauge] for gauge in north["gauge"]], dtype=np.float32) * 2
    assert np.array_equal(stored["day"], north["day"]) and stored["day"].dtype == north["day"].dtype
    assert np.array_equal(stored["low"], north["low"] + shift) and np.array_equal(stored["high"], north["high"] + shift)
    assert stored["quality"].tolist() == north["quality"].tolist()
    # The same root built in code finds the target the files published: one key, one consumer call.
    root = load_config(BasinsWorkflow, config, [overlay], ["basins.scale=2.0"])
    assert run_basins(root, BasinsConsumer(root.basins)) == manifest


def test_doc_sample_is_the_module() -> None:
    text = (REPO_ROOT / "docs" / "library.md").read_text(encoding="utf-8")
    module = Path(basins.__file__).read_text(encoding="utf-8")
    assert text.count(f"```python\n{module}```\n") == 1


# --- all or nothing, every held handle closed once ---

FAULTS = {"lookup": ("gauges", "north"), "table": ("catalogue", FLAT_PARTITION), "attrs": ("station", None)}


@pytest.mark.parametrize("prefetch", [0, 2])
@pytest.mark.parametrize("step", ["begin", "lookup", "table", "attrs", "consume", "finish", "read"])
def test_a_failure_anywhere_publishes_nothing(
    tmp_path: Path, sources: Sources, ledger: Ledger, step: str, prefetch: int
) -> None:
    ledger.unit_rows = 2
    if step in FAULTS:
        field, label = FAULTS[step]
        ledger.failing[(getattr(sources, field), label, 0)] = ValueError(f"the {step} is corrupt")
    if step == "read":  # mid-partition: its second unit
        ledger.failing[(sources.readings, "north", 1)] = ValueError("the read is corrupt")
    recorder = Recorder(None if step in (*FAULTS, "read") else step)
    out = tmp_path / "out"
    with pytest.raises((ConsumerFailure, ReaderError)) as caught:
        run(workflow(bundle(sources, "basins-counted"), out, prefetch), recorder)
    if recorder.failing is None:
        assert isinstance(caught.value, ReaderError) and f"ValueError: the {step} is corrupt" in str(caught.value)
    else:
        assert caught.value is recorder.error
    assert published(out) == []
    assert closed_once(ledger)


def test_a_close_failure_is_attached_to_a_consumer_error(
    tmp_path: Path, sources: Sources, ledger: Ledger, caplog: pytest.LogCaptureFixture
) -> None:
    ledger.close_errors[sources.gauges] = CloseFailure("cannot release the gauges")
    recorder = Recorder("finish")
    out = tmp_path / "out"
    with pytest.raises(ConsumerFailure) as caught:
        run(workflow(bundle(sources, "basins-counted"), out), recorder)
    assert caught.value is recorder.error
    message = f"closing {sources.gauges} failed"
    assert caught.value.__notes__ == [f"{message}: CloseFailure('cannot release the gauges')"]
    assert errors(caplog) == [f"{message}: CloseFailure('cannot release the gauges')"]
    assert published(out) == []
    assert closed_once(ledger)


def test_a_lone_close_failure_is_raised_unlogged(
    tmp_path: Path, sources: Sources, ledger: Ledger, caplog: pytest.LogCaptureFixture
) -> None:
    failure = CloseFailure("cannot release the gauges")
    ledger.close_errors[sources.gauges] = failure
    out = tmp_path / "out"
    with pytest.raises(CloseFailure) as caught:
        run(workflow(bundle(sources, "basins-counted"), out), Recorder())
    assert caught.value is failure
    assert failure.__notes__ == [f"closing {sources.gauges} failed"]
    assert errors(caplog) == []
    assert published(out) == []
    assert closed_once(ledger)


def test_two_close_failures_raise_the_last_opened_and_attach_the_other(
    tmp_path: Path, sources: Sources, ledger: Ledger, caplog: pytest.LogCaptureFixture
) -> None:
    directory = write_files(tmp_path / "files", {"x": gauge_rows(2), "y": gauge_rows(2)})
    x, y = directory / f"x{SUFFIX}", directory / f"y{SUFFIX}"
    ledger.close_errors.update({x: CloseFailure("x"), y: CloseFailure("y")})
    inputs = {**bundle(sources), "files": resource("basins-files", directory, GAUGES_COLUMNS, AccessMode.LOOKUP)}
    out = tmp_path / "out"
    with pytest.raises(CloseFailure) as caught:
        run(workflow(inputs, out), Asker(lambda resources: [resources.lookup("files", label) for label in "xy"]))
    assert caught.value is ledger.close_errors[y]  # closed first: the handles close in reverse order of opening
    assert caught.value.__notes__ == [f"closing {y} failed", f"closing {x} failed: CloseFailure('x')"]
    assert errors(caplog) == [f"closing {x} failed: CloseFailure('x')"]
    assert published(out) == []
    assert closed_once(ledger)


@pytest.mark.parametrize("prefetch", [0, 2])
@pytest.mark.parametrize("library", [True, False])
def test_a_one_pass_close_failure_fails_the_read_at_the_next_file(
    tmp_path: Path, ledger: Ledger, caplog: pytest.LogCaptureFixture, library: bool, prefetch: int
) -> None:
    directory = write_files(tmp_path / "files", {"x": gauge_rows(2), "y": gauge_rows(2)})
    x, y = directory / f"x{SUFFIX}", directory / f"y{SUFFIX}"
    failure: Exception = OSError("cannot release x") if library else CloseFailure("cannot release x")
    ledger.close_errors[x] = failure
    out = tmp_path / "out"
    inputs = {READINGS: resource("basins-files", directory, GAUGES_COLUMNS, AccessMode.STREAM)}
    with pytest.raises((ReaderError, CloseFailure)) as caught:
        run(workflow(inputs, out, prefetch), Collector())
    if library:
        assert isinstance(caught.value, ReaderError)
        assert caught.value.location == Location(str(y), 0, 0, partition="y")
        assert caught.value.__cause__ is failure
    else:
        assert caught.value is failure
    assert failure.__notes__ == [f"closing {x} failed"]
    assert errors(caplog) == [f"closing {x} failed: {failure!r}"]
    assert published(out) == []
    assert closed_once(ledger)


def test_a_session_closed_with_its_generator_raises_the_close_failure(sources: Sources, ledger: Ledger) -> None:
    reader = counted_reader(sources.gauges, GAUGES_COLUMNS)

    def held() -> Generator[None, None, None]:
        with reader.session(retain=True):
            list(reader.read_partition("north"))
            yield

    generator = held()
    next(generator)
    failure = CloseFailure("cannot release the gauges")
    ledger.close_errors[sources.gauges] = failure
    with pytest.raises(CloseFailure) as caught:
        generator.close()
    assert caught.value is failure
    assert closed_once(ledger)


@pytest.mark.parametrize("fault", ["contract", "library"])
def test_a_failing_read_keeps_its_error_when_its_close_fails(
    tmp_path: Path, ledger: Ledger, caplog: pytest.LogCaptureFixture, fault: str
) -> None:
    directory = write_files(tmp_path / "files", {"x": gauge_rows(2)})
    x = directory / f"x{SUFFIX}"
    failure = CloseFailure("cannot release x")
    ledger.close_errors[x] = failure
    expected: type[Exception] = ContractError
    if fault == "contract":
        ledger.bad.add((x, "x", 0))
    else:
        ledger.convert_error = ValueError("cannot convert")
        expected = ReaderError
    with pytest.raises(expected) as caught:  # outside a session, as `produce` reads
        list(files_reader(directory).batches())
    assert caught.value.__notes__ == [f"closing the read failed: {failure!r}"]
    assert errors(caplog) == [f"closing the read failed: {failure!r}"]
    assert closed_once(ledger)


def suspended(reader: Reader, label: Partition) -> Generator[Batch, None, None]:
    """A read of `label` suspended after its first batch inside a one-pass session of `reader`, which has ended."""

    def read() -> Generator[Batch, None, None]:
        with reader.session(retain=False):
            batches = reader.read_partition(label)
            next(batches)
            return batches

    return bounded(read)


def test_a_read_resumed_after_its_session_ended_keeps_its_contract_error(
    tmp_path: Path, ledger: Ledger, caplog: pytest.LogCaptureFixture
) -> None:
    directory = write_files(tmp_path / "files", {"x": gauge_rows(2)})
    x = directory / f"x{SUFFIX}"
    ledger.unit_rows = 1
    ledger.bad.add((x, "x", 1))
    batches = suspended(files_reader(directory), "x")
    (handle,) = ledger.handles
    assert handle.closes == 0  # in use by the suspended read
    failure = CloseFailure("cannot release x")
    ledger.close_errors[x] = failure
    with pytest.raises(ContractError) as caught:
        next(batches)
    assert caught.value.__notes__ == [f"closing the read failed: {failure!r}"]
    assert errors(caplog) == [f"closing {x} failed: {failure!r}", f"closing the read failed: {failure!r}"]
    assert closed_once(ledger)


def test_a_failing_cleanup_leaves_the_session_serving(tmp_path: Path, ledger: Ledger) -> None:
    directory = write_files(tmp_path / "files", {"x": gauge_rows(2), "y": gauge_rows(2)})
    ledger.cleanup_errors[directory / f"x{SUFFIX}"] = CloseFailure("cleanup failed")
    reader = files_reader(directory)
    with reader.session(retain=True):
        with pytest.raises(CloseFailure, match="cleanup failed"):
            list(reader.read_partition("x"))
        assert len(list(reader.read_partition("y"))) == 1
    assert closed_once(ledger)


@pytest.mark.parametrize("inside", [False, True])
def test_a_suspended_read_closes_its_handle_at_its_own_exit(
    tmp_path: Path, ledger: Ledger, caplog: pytest.LogCaptureFixture, inside: bool
) -> None:
    directory = write_files(tmp_path / "files", {"x": gauge_rows(2)})
    x = directory / f"x{SUFFIX}"
    ledger.unit_rows = 1
    error = ValueError("the second unit is corrupt")
    ledger.failing[(x, "x", 1)] = error
    batches = suspended(files_reader(directory), "x")
    (handle,) = ledger.handles
    assert handle.closes == 0
    failure = CloseFailure("cannot release x")
    ledger.close_errors[x] = failure
    if inside:  # a failure raised inside the reader's `with`: the close failure attached to it
        with pytest.raises(ReaderError) as caught:
            next(batches)
        assert caught.value.__cause__ is error
        assert error.__notes__ == [f"closing {x} failed: {failure!r}"]
    else:  # closed by its caller: the close failure raised from `close()`
        with pytest.raises(CloseFailure) as raised:
            batches.close()
        assert raised.value is failure
    assert errors(caplog) == [f"closing {x} failed: {failure!r}"]
    assert closed_once(ledger)


def test_a_new_session_reads_while_an_old_read_is_suspended(tmp_path: Path, ledger: Ledger) -> None:
    directory = write_files(tmp_path / "files", {"x": gauge_rows(4)})
    ledger.unit_rows = 2
    reader = files_reader(directory)
    old = suspended(reader, "x")

    def again() -> list[Batch]:
        with reader.session(retain=False):
            return list(reader.read_partition("x"))

    assert [batch.rows for batch in bounded(again)] == [2, 2]
    first, second = ledger.handles
    assert (first.closes, second.closes) == (0, 1)
    old.close()
    assert closed_once(ledger)


@pytest.mark.parametrize("retain", [False, True])
def test_an_opener_holding_another_key_completes(tmp_path: Path, ledger: Ledger, retain: bool) -> None:
    directory = write_files(tmp_path / "files", {"x": gauge_rows(2), "y": gauge_rows(2)})
    x, y = directory / f"x{SUFFIX}", directory / f"y{SUFFIX}"
    reader = files_reader(directory)

    def opener() -> Handle:
        with reader.hold(y, partial(open_handle, y)):
            pass
        return open_handle(x)

    def session() -> None:
        with reader.session(retain=retain), reader.hold(x, opener):
            pass

    bounded(session)
    assert [handle.path for handle in ledger.handles] == [y, x]
    assert closed_once(ledger)


def test_a_nested_with_keeps_its_key_open_in_a_one_pass_session(tmp_path: Path, ledger: Ledger) -> None:
    directory = write_files(tmp_path / "files", {"x": gauge_rows(2), "y": gauge_rows(2)})
    x, y = directory / f"x{SUFFIX}", directory / f"y{SUFFIX}"
    reader = files_reader(directory)
    with reader.session(retain=False), reader.hold(x, partial(open_handle, x)) as outer:
        with reader.hold(x, partial(open_handle, x)) as inner:
            assert inner is outer
        with reader.hold(y, partial(open_handle, y)):  # its sweep closes idle handles only
            assert ledger.open_now({x, y}) == 2
    assert [handle.path for handle in ledger.handles] == [x, y]
    assert closed_once(ledger)


@pytest.mark.parametrize("retain", [False, True])
def test_a_with_entered_after_its_session_ended_is_the_openers_own(
    tmp_path: Path, ledger: Ledger, retain: bool
) -> None:
    directory = write_files(tmp_path / "files", {"x": gauge_rows(2)})
    x = directory / f"x{SUFFIX}"
    reader = files_reader(directory)
    with reader.session(retain=retain):
        late = reader.hold(x, partial(open_handle, x))  # entered after the end, as a producer racing the end may
    with late:
        assert ledger.open_now({x}) == 1
    assert closed_once(ledger)


def test_a_session_inside_a_session_is_refused(tmp_path: Path) -> None:
    reader = files_reader(write_files(tmp_path / "files", {"x": gauge_rows(2)}))
    with (
        reader.session(retain=False),
        pytest.raises(ValueError, match="cannot start inside another session"),
        reader.session(retain=True),
    ):
        pass


# --- a producer stuck past its join ---


class Waiter(Collector):
    """Raises `error` on its first batch, once the producer is stuck."""

    def __init__(self) -> None:
        super().__init__()
        self.error = ConsumerFailure("stopped while the producer is stuck")

    def consume(self, directory: Path, batch: Batch) -> None:
        assert batch.rows == BATCH_ROWS  # a first unit of `batch_rows` rows passes the re-batcher at once
        assert LEDGER.blocked.wait(BOUND_S)
        raise self.error


@pytest.mark.parametrize("where", ["read", "open", "close"])
def test_a_stuck_producer_fails_the_run_within_the_bound(
    tmp_path: Path, ledger: Ledger, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, where: str
) -> None:
    monkeypatch.setattr("dare.streaming.PRODUCER_JOIN_TIMEOUT_S", 0.05)
    directory = write_files(tmp_path / "files", {"a": gauge_rows(BATCH_ROWS), "b": gauge_rows(BATCH_ROWS)})
    a, b = directory / f"a{SUFFIX}", directory / f"b{SUFFIX}"
    ledger.paused = (where, a if where == "close" else b)  # inside b's `with`, inside b's opener, inside a's sweep
    if where == "close":
        ledger.close_errors[a] = OSError("cannot release a")
    inputs = {READINGS: resource("basins-files", directory, GAUGES_COLUMNS, AccessMode.STREAM)}
    consumer = Waiter()
    out = tmp_path / "out"
    try:
        with pytest.raises(ConsumerFailure) as caught:
            bounded(lambda: run(workflow(inputs, out, prefetch=2), consumer))
        assert caught.value is consumer.error
        assert any("stopping the producer failed" in note for note in caught.value.__notes__)
        assert any("did not stop" in message for message in errors(caplog))
        assert published(out) == []
    finally:
        ledger.release.set()
        join_producers()
    if where == "close":  # the sweep's close fails once released, logged naming its key; b is never opened
        assert any(message.startswith(f"closing {a} failed") for message in errors(caplog))
        assert [handle.path for handle in ledger.handles] == [a]
    else:  # b, in use at the session's end or opened after it, closed by its own `with`
        assert [handle.path for handle in ledger.handles] == [a, b]
    assert closed_once(ledger)


# --- one listing and one open per file ---


class Looker(Collector):
    """Looks up the stream's partition in `gauges` at its first batch, and every partition again in `finish`, counting
    the stream's files open at each batch."""

    def __init__(self, stream_files: Collection[Path]) -> None:
        super().__init__()
        self.stream_files = stream_files
        self.in_use: list[int] = []
        self.during: dict[Partition, Batch] = {}
        self.after: dict[Partition, Batch] = {}
        self._resources: Resources | None = None

    def begin(self, directory: Path, resources: Resources) -> None:
        self._resources = resources

    def consume(self, directory: Path, batch: Batch) -> None:
        assert self._resources is not None
        self.in_use.append(LEDGER.open_now(self.stream_files))
        if batch.partition not in self.during:
            self.during[batch.partition] = self._resources.lookup(GAUGES, batch.partition)
        super().consume(directory, batch)

    def finish(self, directory: Path) -> int:
        assert self._resources is not None
        self.after = {label: self._resources.lookup(GAUGES, label) for label in self._resources.partitions(GAUGES)}
        return super().finish(directory)


@pytest.mark.parametrize("prefetch", [0, 2])
# One file per partition catches a lookup that stops retaining and a stream holding two of its files at once; one
# archive per resource catches a stream that reopens its one file for each partition.
@pytest.mark.parametrize(
    ("reader", "writer"),
    [("basins-files", write_files), ("basins-counted", write_one_archive)],
    ids=["files", "archive"],
)
def test_one_listing_one_open(
    tmp_path: Path,
    ledger: Ledger,
    prefetch: int,
    reader: str,
    writer: Callable[[Path, Mapping[Partition, Mapping[str, NDArray[Any]]]], Path],
) -> None:
    labels = ["p1", "p2", "p3"]
    streamed = writer(tmp_path / "stream", {label: gauge_rows(4, 10 * index) for index, label in enumerate(labels)})
    looked_up = writer(tmp_path / "lookup", {label: gauge_rows(2, 10 * index) for index, label in enumerate(labels)})
    inputs = {
        READINGS: resource(reader, streamed, GAUGES_COLUMNS, AccessMode.STREAM),
        GAUGES: resource(reader, looked_up, GAUGES_COLUMNS, AccessMode.LOOKUP),
    }
    stream_files = set((tmp_path / "stream").glob(f"*{SUFFIX}"))
    looker = Looker(stream_files)
    run(workflow(inputs, tmp_path / "out", prefetch), looker)
    assert ledger.listings == {str(streamed): 1, str(looked_up): 1}
    files = sorted([*stream_files, *(tmp_path / "lookup").glob(f"*{SUFFIX}")])
    assert sorted(handle.path for handle in ledger.handles) == files  # the re-reads after the stream opened nothing
    assert closed_once(ledger)
    assert max(looker.in_use) <= 1
    for label in labels:
        assert_batch(looker.during[label], gauge_rows(2, 10 * labels.index(label)), label)
        assert_batch(looker.after[label], gauge_rows(2, 10 * labels.index(label)), label)


class Spy:
    """The files one library entry point opened, and each close of what it returned, with their threads: what the
    wrapped call returns is entered by the reader's `with` as before, the library's own value inside."""

    def __init__(self) -> None:
        self.events: list[tuple[str, str, str]] = []

    def wrap(self, function: Callable[..., Any]) -> Callable[..., Any]:
        def opened(*args: Any, **kwargs: Any) -> Spied:
            name = str(args[0])
            self.events.append(("open", name, threading.current_thread().name))
            return Spied(self, name, function(*args, **kwargs))

        return opened

    def count(self, event: str, names: Collection[str]) -> int:
        return sum(kind == event and name in names for kind, name, _ in self.events)

    def open_now(self, names: Collection[str]) -> int:
        return self.count("open", names) - self.count("close", names)

    def threads(self, names: Collection[str]) -> set[str]:
        return {thread for _, name, thread in self.events if name in names}


class Spied:
    def __init__(self, spy: Spy, name: str, value: Any) -> None:
        self._spy = spy
        self._name = name
        self._value = value

    def __enter__(self) -> Any:
        return self._value.__enter__()

    def __exit__(self, *exc: Any) -> Any:
        self._spy.events.append(("close", self._name, threading.current_thread().name))
        return self._value.__exit__(*exc)


def refusing_paths(function: Callable[..., Any]) -> Callable[..., Any]:
    """`function`, failing the test when given a file name: every file a built-in reads is opened through `hold`."""

    def call(*args: Any, **kwargs: Any) -> Any:
        assert not isinstance(args[0], str | PurePath), f"{function} was given {args[0]!r}"
        return function(*args, **kwargs)

    return call


def spied(monkeypatch: pytest.MonkeyPatch, fmt: str) -> Spy:
    spy = Spy()
    for module, name in ENTRY_POINTS[fmt]:
        monkeypatch.setattr(module, name, spy.wrap(getattr(module, name)))
    for module, name in PATHLESS:
        monkeypatch.setattr(module, name, refusing_paths(getattr(module, name)))
    return spy


def builtin(fmt: str, source: Path, options: Mapping[str, Any], batch_rows: int = 16) -> Reader:
    return builtin_reader(fmt, source, batch_rows, **options)


def builtin_resource(fmt: str, source: Path, options: Mapping[str, Any], access: AccessMode) -> Resource:
    """`source`, a file or directory of the format `fmt` holding `mixed`, as a resource of `access`."""
    return Resource(
        reader=fmt,
        source=str(source),
        options={**OPTIONS.get(fmt, {}), **options},
        columns=MIXED_COLUMNS,
        access=access,
    )


def recorded_units(monkeypatch: pytest.MonkeyPatch, reader: Reader) -> list[str]:
    """The thread that converts each unit `reader`'s class reads from now on, in order."""
    units: list[str] = []
    convert = type(reader)._to_arrays

    def recorded(self: Reader, item: Any, location: Location) -> Mapping[str, NDArray[Any]]:
        units.append(threading.current_thread().name)
        return convert(self, item, location)

    monkeypatch.setattr(type(reader), "_to_arrays", recorded)
    return units


@pytest.mark.parametrize(("fmt", "options"), BUILTIN_CASES)
def test_builtin_one_open(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fmt: str, options: dict[str, Any]) -> None:
    source = write(fmt, tmp_path, mixed())
    reader = builtin(fmt, source, options)
    files = {str(path) for path in reader.resolve()}
    spy = spied(monkeypatch, fmt)
    with reader.session(retain=False):
        stream = list(reader.batches())
    assert spy.count("open", files) == spy.count("close", files) == len(files)
    spy.events.clear()
    with reader.session(retain=True):
        again = list(reader.batches())
        rereads = [list(reader.read_partition(FLAT_PARTITION)) for _ in range(2)]
        assert spy.count("open", files) == len(files)
    assert spy.count("close", files) == len(files)
    for batches in (again, *rereads):
        assert_same_batches(batches, stream)


@pytest.mark.parametrize(("fmt", "options"), BUILTIN_CASES)
def test_builtins_through_run_task(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fmt: str, options: dict[str, Any]
) -> None:
    source = write(fmt, tmp_path, mixed())
    reader = builtin(fmt, source, options)
    files = {str(path) for path in reader.resolve()}
    units = recorded_units(monkeypatch, reader)
    received: dict[int, list[Batch]] = {}
    for prefetch in (0, 2):
        spy = spied(monkeypatch, fmt)
        units.clear()
        collector = Watcher()
        run_task(
            task="builtin",
            root=tmp_path / f"out{prefetch}",
            inputs={"data": builtin_resource(fmt, source, options, AccessMode.STREAM)},
            stream=StreamSection(batch_rows=16, prefetch_batches=prefetch),
            sections={},
            consumer=collector,
        )
        assert spy.open_now(files) == 0  # the manifest's hashing opens the files too, through `Path.open` for npy
        if prefetch == 0:
            calling = threading.current_thread().name
            assert not any(collector.producers)
            assert spy.threads(files) == {calling} and set(units) == {calling}
        received[prefetch] = collector.batches
    assert_same_batches(received[2], received[0])


@pytest.mark.parametrize(("fmt", "options"), BUILTIN_CASES)
def test_a_builtin_file_opened_read_and_closed_by_three_threads(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fmt: str, options: dict[str, Any]
) -> None:
    """The threads a prefetched stream's handle may meet (docs/adr/0010-reader-sessions.md): one opens every file and
    reads it once, a second reads it again through the handles the first opened, a third ends the session, and the
    data are a one-thread read's."""
    reader = builtin(fmt, write(fmt, tmp_path, mixed()), options)
    alone = list(reader.batches())
    files = {str(path) for path in reader.resolve()}
    spy = spied(monkeypatch, fmt)
    units = recorded_units(monkeypatch, reader)
    session = reader.session(retain=True)
    session.__enter__()
    ending = threading.Event()

    def end() -> None:
        ending.set()
        session.__exit__(None, None, None)

    try:
        first = bounded(lambda: list(reader.batches()), "opener")
        second = bounded(lambda: list(reader.read_partition(FLAT_PARTITION)), "reader")
        bounded(end, "closer")
    finally:
        if not ending.is_set():  # a step before failed: its files close here, not at some later garbage collection
            session.__exit__(None, None, None)
    events = [(event, thread) for event, name, thread in spy.events if name in files]
    assert events == [("open", "opener")] * len(files) + [("close", "closer")] * len(files)
    assert set(units) == {"opener", "reader"}
    assert_same_batches(first, alone)
    assert_same_batches(second, alone)


class Beside(Watcher):
    """A `ResourceConsumer` that looks up `same`, a second resource over the streamed source, whole: at its first batch,
    when it records how many of the source's `files` are open, and again in `finish`."""

    def __init__(self, spy: Spy, files: Collection[str]) -> None:
        super().__init__()
        self._spy = spy
        self._files = files
        self.open_at_first = 0
        self.looked_up: list[Batch] = []

    def begin(self, directory: Path, resources: Resources) -> None:
        self._resources = resources

    def consume(self, directory: Path, batch: Batch) -> None:
        super().consume(directory, batch)
        if len(self.batches) == 1:
            self.looked_up.append(self._resources.lookup("same", FLAT_PARTITION))
            self.open_at_first = self._spy.open_now(self._files)

    def finish(self, directory: Path) -> int:
        self.looked_up.append(self._resources.lookup("same", FLAT_PARTITION))
        return super().finish(directory)


@pytest.mark.parametrize(("fmt", "options"), BUILTIN_CASES)
def test_a_prefetching_stream_beside_a_lookup_of_the_same_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fmt: str, options: dict[str, Any]
) -> None:
    """The producer's thread streams a source the consumer's thread looks up (docs/adr/0010-reader-sessions.md): each
    resource's reader holds a handle of its own on every file, both open at once, and the data are those of a run
    without a producer. The two reads need not overlap in time."""
    source = write(fmt, tmp_path, mixed())
    files = {str(path) for path in builtin(fmt, source, options).resolve()}
    inputs = {
        "data": builtin_resource(fmt, source, options, AccessMode.STREAM),
        "same": builtin_resource(fmt, source, options, AccessMode.LOOKUP),
    }
    received: dict[int, list[Batch]] = {}
    for prefetch in (0, 2):
        spy = spied(monkeypatch, fmt)
        beside = Beside(spy, files)
        run_task(
            task="builtin",
            root=tmp_path / f"out{prefetch}",
            inputs=inputs,
            stream=StreamSection(batch_rows=3, prefetch_batches=prefetch),  # 17 batches: a producer outlives the first
            sections={},
            consumer=beside,
        )
        assert beside.producers[0] == (prefetch > 0)
        assert beside.open_at_first == 2 * len(files)
        assert spy.open_now(files) == 0
        assert_same_batches(beside.looked_up, [joined(beside.batches, FLAT_PARTITION)] * 2)
        received[prefetch] = beside.batches
    assert_same_batches(received[2], received[0])


def test_a_part_directory_holds_one_part_at_a_time(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    arrays = mixed()
    parts = {
        f"part-{index}.parquet": {name: array[10 * index : 10 * index + 10] for name, array in arrays.items()}
        for index in range(5)
    }
    directory = write_parquet_parts(tmp_path / "parts", parts)
    reader = builtin("parquet", directory, {}, batch_rows=4)
    files = {str(path) for path in reader.resolve()}
    spy = spied(monkeypatch, "parquet")
    with reader.session(retain=False):
        for _ in reader.batches():
            assert spy.open_now(files) <= 1
    assert spy.count("open", files) == 5 and spy.open_now(files) == 0


def test_a_compressed_text_file_reads_through_streams_of_its_own(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    plain = write("csv", tmp_path, mixed())
    compressed = plain.with_name(f"{plain.name}.gz")
    compressed.write_bytes(gzip.compress(plain.read_bytes()))
    expected = list(builtin("csv", plain, {}).batches())
    reader = builtin("csv", compressed, {})
    name = {str(compressed)}
    spy = spied(monkeypatch, "csv")
    with reader.session(retain=True):
        assert_same_batches(list(reader.batches()), expected)
        assert spy.open_now(name) == 1  # the held stream, which cannot seek and is never read
        assert_same_batches(list(reader.read_partition(FLAT_PARTITION)), expected)
        assert spy.open_now(name) == 1
    assert spy.count("open", name) == 5 and spy.open_now(name) == 0  # the held one, and one per pass


@pytest.mark.parametrize("memory_map", [False, True])
def test_an_npy_column_of_python_objects_is_refused_at_its_header(tmp_path: Path, memory_map: bool) -> None:
    directory = write("npy", tmp_path, mixed())
    np.save(directory / "flag.npy", np.array([True, "x"] * 25, dtype=object), allow_pickle=True)
    with pytest.raises(ReaderError) as caught:
        list(builtin("npy", directory, {"memory_map": memory_map}).batches())
    assert caught.value.location == Location(str(directory), 0, 0, column="flag")
    assert caught.value.message == "dtype object holds Python objects"
    (directory / "flag.npy").unlink()
    np.save(directory / "flag.npy", mixed()["flag"])
    level = directory / "level.npy"
    level.write_bytes(level.read_bytes()[:-8])
    with pytest.raises(ReaderError) as caught:  # the size check, at the same location
        list(builtin("npy", directory, {"memory_map": memory_map}).batches())
    assert caught.value.location == Location(str(directory), 0, 0, column="level")
    assert caught.value.message.startswith("file holds ")


def test_a_compressed_json_lines_file_of_whitespace_reads_as_zero_rows(tmp_path: Path) -> None:
    path = tmp_path / "blank.jsonl.gz"
    path.write_bytes(gzip.compress(b" \n\t\r\n"))
    assert list(builtin("jsonl", path, {}).batches()) == []


def corrupted(path: Path, fmt: str) -> Path:
    """A copy of the text file `path` whose middle row holds a value its column cannot take."""
    lines = path.read_text(encoding="utf-8").splitlines(keepends=True)
    middle = len(lines) // 2
    lines[middle] = '{"time_ns": "x"}\n' if fmt == "jsonl" else "x," + lines[middle].split(",", 1)[1]
    broken = path.with_name(f"broken-{path.name}")
    broken.write_text("".join(lines), encoding="utf-8")
    return broken


@pytest.mark.parametrize("block_size", [4096, None])
@pytest.mark.parametrize("fmt", ["csv", "jsonl"])
def test_a_text_file_reads_again_through_its_held_stream(tmp_path: Path, fmt: str, block_size: int | None) -> None:
    rows = {name: np.resize(array, 3000) for name, array in mixed().items()}
    path = write(fmt, tmp_path, rows)
    options = {} if block_size is None else {"block_size": block_size}
    reader = builtin(fmt, path, options, batch_rows=500)
    with reader.session(retain=True):
        first = list(reader.batches())
        again = list(reader.read_partition(FLAT_PARTITION))
    assert sum(batch.rows for batch in first) == 3000
    assert_same_batches(again, first)
    broken = corrupted(path, fmt)
    with pytest.raises(ReaderError) as today:
        list(builtin(fmt, broken, options).batches())
    reader = builtin(fmt, broken, options)
    with reader.session(retain=True):
        for read in (reader.batches, partial(reader.read_partition, FLAT_PARTITION)):
            with pytest.raises(ReaderError) as caught:
                list(read())
            assert str(caught.value) == str(today.value)


def reading_late(parse: Callable[..., Any], sources: list[Any]) -> Callable[..., Any]:
    """`parse`, first reading a block from the stream its previous call parsed, as that parser's read-ahead may still do
    on a thread of its own after the parser closed: deterministic where the race is not."""

    def call(source: Any, *args: Any, **kwargs: Any) -> Any:
        if sources:
            sources[-1].read(4096)
        sources.append(source)
        return parse(source, *args, **kwargs)

    return call


@pytest.mark.parametrize(("fmt", "module", "name"), [("csv", pacsv, "open_csv"), ("jsonl", pajson, "open_json")])
def test_a_parsers_late_read_leaves_the_next_pass_whole(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fmt: str, module: object, name: str
) -> None:
    path = write(fmt, tmp_path, {column: np.resize(array, 3000) for column, array in mixed().items()})
    expected = list(builtin(fmt, path, {}).batches())
    monkeypatch.setattr(module, name, reading_late(getattr(module, name), []))
    reader = builtin(fmt, path, {})
    with reader.session(retain=True):
        assert_same_batches(list(reader.batches()), expected)
        assert_same_batches(list(reader.read_partition(FLAT_PARTITION)), expected)


# --- pulled partitions ---


PULLED = "pulled"  # the one resource of a pulled task
PULLED_DATA = {"p1": gauge_rows(3), "p2": gauge_rows(2, start=10), "p3": gauge_rows(4, start=20)}


@pytest.fixture
def pulled(tmp_path: Path) -> Resource:
    """A `random` resource over `PULLED_DATA`, one file per partition."""
    source = write_files(tmp_path / PULLED, PULLED_DATA)
    return resource("basins-files", source, GAUGES_COLUMNS, AccessMode.RANDOM)


class Puller(Collector):
    """A `ResourceConsumer` pulling the partitions `labels`, in that order, in `finish`: it keeps each batch, and how
    many of the ledger's handles are open after each pull."""

    def __init__(self, labels: Sequence[Partition]) -> None:
        super().__init__()
        self.labels = labels
        self.open_after: list[int] = []

    def begin(self, directory: Path, resources: Resources) -> None:
        self._resources = resources

    def finish(self, directory: Path) -> int:
        for label in self.labels:
            self.batches.append(self._resources.lookup(PULLED, label))
            self.open_after.append(LEDGER.open_now())
        return super().finish(directory)


def assert_pulled(puller: Puller) -> None:
    """Every pull gave its partition whole."""
    for label, batch in zip(puller.labels, puller.batches, strict=True):
        assert_batch(batch, PULLED_DATA[label], label)


def test_a_pulled_resource_keeps_one_partitions_files_open_at_a_time(
    tmp_path: Path, pulled: Resource, ledger: Ledger
) -> None:
    """docs/library.md, "Pulled partitions": a pulled resource "keeps one partition's files open at a time however many
    the consumer pulls"."""
    puller = Puller(["p1", "p2", "p3"])
    run(workflow({PULLED: pulled}, tmp_path / "out"), puller)
    assert_pulled(puller)
    assert ledger.opened_beside == [0, 0, 0]  # a file closes before the next one opens
    assert max(puller.open_after) <= 1
    assert closed_once(ledger)


def test_a_file_pulled_again_after_another_is_reopened(tmp_path: Path, pulled: Resource, ledger: Ledger) -> None:
    """docs/library.md, "Pulled partitions": a consumer may pull "a partition pulled twice included", "at the cost of
    reopening a file pulled again after another"; two pulls in a row share one open."""
    puller = Puller(["p1", "p1", "p2", "p1"])
    run(workflow({PULLED: pulled}, tmp_path / "out"), puller)
    assert_pulled(puller)
    assert [handle.path.stem for handle in ledger.handles] == ["p1", "p2", "p1"]
    assert closed_once(ledger)


class Delegator(Puller):
    """A `Puller` that then has a thread `worker` read the partition p2 through a reader built there from `section`,
    while the consumer's own handle on that file is still held."""

    def __init__(self, section: Resource) -> None:
        super().__init__(["p2"])
        self.section = section
        self.worked: list[Batch] = []

    def finish(self, directory: Path) -> int:
        rows = super().finish(directory)
        self.worked = bounded(lambda: list(build_reader(self.section, BATCH_ROWS).read_partition("p2")), "worker")
        return rows


def test_a_worker_thread_reads_through_its_own_reader(tmp_path: Path, pulled: Resource, ledger: Ledger) -> None:
    """docs/library.md, "Pulled partitions": "`Resources` serves the consumer's thread only", and a worker, "in another
    thread or process, builds its own reader from the resource's section with `build_reader` and reads
    `read_partition(label)`"."""
    delegator = Delegator(pulled)
    run(workflow({PULLED: pulled}, tmp_path / "out"), delegator)
    assert_pulled(delegator)
    assert_batch(joined(delegator.worked, "p2"), PULLED_DATA["p2"], "p2")
    calling = threading.current_thread().name
    assert [handle.path.stem for handle in ledger.handles] == ["p2", "p2"]
    assert [handle.events for handle in ledger.handles] == [
        [("open", calling), ("close", calling)],
        [("open", "worker"), ("close", "worker")],
    ]
    assert ledger.opened_beside == [0, 1]  # beside the consumer's handle, not through it


def test_a_pulled_driver_under_each_upstream_form(tmp_path: Path, pulled: Resource) -> None:
    """docs/library.md, "Pulled partitions": "The key, the publication and the `upstream` forms are those of a streamed
    task", with the listing and `rows_in` 0 in the manifest; the three forms are those listed under "`run_task`"."""
    streamed = pulled.model_copy(update={"access": AccessMode.STREAM})
    first = run(workflow({PULLED: streamed}, tmp_path / "first"), StationsConsumer(), task="copies")
    target = target_dir(tmp_path / "first", "copies", first.key)  # one archive per partition, named by its label
    copied = pulled.model_copy(update={"source": str(target)})
    forms: dict[str, tuple[Path | dict[str, Path] | None, str | None, dict[str, str]]] = {
        "files": (None, None, {}),
        "target": (target, target.name, {}),
        "mapping": ({PULLED: target}, None, {PULLED: target.name}),
    }
    for form, (upstream, upstream_key, upstream_keys) in forms.items():
        puller = Puller(list(PULLED_DATA))
        manifest = run(workflow({PULLED: copied}, tmp_path / form), puller, upstream=upstream)
        assert published(tmp_path / form) == [target_dir(tmp_path / form, TASK, manifest.key).name], form
        assert (manifest.upstream_key, manifest.upstream_keys) == (upstream_key, upstream_keys), form
        assert (manifest.partitions, manifest.rows_in) == (list(PULLED_DATA), 0), form
        assert_pulled(puller)


def test_a_second_random_resource_is_refused(tmp_path: Path, pulled: Resource) -> None:
    """docs/library.md, "Resources and access modes": a bundle is "driven by exactly one, streamed or pulled", so "a
    second `random`, is a `ConfigError` at its `access`"."""
    out = tmp_path / "out"
    with pytest.raises(ConfigError) as caught:
        run(workflow({"a": pulled, "b": pulled}, out), Puller([]))
    assert str(caught.value) == "inputs.b.access: a task is driven by one resource: 'a' already does"
    assert published(out) == []


# --- a source that lists no partition ---


# Quoted by the guides; `test_guides.py` checks the quote.
@register_reader
class SparseReader(BasinsReader):
    """The sample's reader over an archive that may hold no basin yet."""

    name = "basins-sparse"
    ACCEPTS_EMPTY_LISTING = True


@pytest.fixture
def bare(tmp_path: Path) -> Path:
    """An archive holding attributes and no partition."""
    return write_archive(tmp_path / "bare.npz", {}, **ATTRIBUTES)


class Teller(Collector):
    """A consumer keeping the name of each call it receives, a partition's end among them."""

    def __init__(self) -> None:
        super().__init__()
        self.calls: list[str] = []

    def begin(self, directory: Path, resources: Resources) -> None:
        self.calls.append("begin")

    def consume(self, directory: Path, batch: Batch) -> None:
        self.calls.append("consume")

    def end_partition(self, directory: Path, label: Partition) -> None:
        self.calls.append("end_partition")

    def finish(self, directory: Path) -> int:
        self.calls.append("finish")
        return super().finish(directory)


NOTHING_CLEANED = {
    "rows_in": 0,
    "rows_out": 0,
    "drops": {"flatline.low+high": 0, "ordering.day.duplicate": 0, "ordering.day.out_of_order": 0},
    "fills": {},
    "first_rows": {},
}


@pytest.mark.parametrize(
    ("access", "prefetch", "rules", "reports"),
    [
        (AccessMode.STREAM, 0, RULES, {"report.json": NOTHING_CLEANED}),
        (AccessMode.STREAM, 2, RULES, {"report.json": NOTHING_CLEANED}),
        (AccessMode.RANDOM, 0, (), {}),
    ],
    ids=["stream", "prefetched", "pulled"],
)
def test_a_driver_that_lists_no_partition_publishes(
    tmp_path: Path,
    bare: Path,
    access: AccessMode,
    prefetch: int,
    rules: tuple[dict[str, Any], ...],
    reports: dict[str, Any],
) -> None:
    """The target is published, its manifest naming no partition: the consumer is told of no batch and of no end, and a
    streamed task's report counts no row."""
    out = tmp_path / "out"
    teller = Teller()
    driver = resource("basins-sparse", bare, READINGS_COLUMNS, access, rules)
    manifest = run(workflow({READINGS: driver}, out, prefetch), teller)
    assert teller.calls == ["begin", "finish"]
    target = target_dir(out, TASK, manifest.key)
    written = {path.name: json.loads(path.read_text(encoding="utf-8")) for path in target.iterdir()}
    recorded = written.pop("manifest.json")
    assert (recorded["partitions"], recorded["rows_in"], recorded["rows_out"]) == ([], 0, 0)
    assert written == reports


def test_a_table_and_a_lookup_that_list_no_partition(tmp_path: Path, sources: Sources, bare: Path) -> None:
    """Beside a stream of two basins, the table is a batch of the contract's names and dtypes without a row, and the
    lookup lists no label and refuses any."""
    inputs = bundle(sources)
    inputs[CATALOGUE] = resource("basins-sparse", bare, CATALOGUE_COLUMNS, AccessMode.TABLE)
    inputs[GAUGES] = resource("basins-sparse", bare, GAUGES_COLUMNS, AccessMode.LOOKUP)

    def ask(resources: Resources) -> None:
        no_rows = {column.name: np.empty(0, column.numpy_dtype) for column in CATALOGUE_COLUMNS}
        assert_batch(resources.table(CATALOGUE), no_rows, FLAT_PARTITION)
        assert resources.partitions(GAUGES) == ()
        for label in ("north", FLAT_PARTITION):
            with pytest.raises(ReaderError) as caught:
                resources.lookup(GAUGES, label)
            assert str(caught.value) == f"source={bare} batch=0 rows=0-?: no partition {label!r} in the source"

    assert run(workflow(inputs, tmp_path / "out"), Asker(ask)).partitions == LABELS


def test_an_empty_table_without_columns_is_refused(tmp_path: Path, sources: Sources, bare: Path) -> None:
    """A subclass of `Resource` may declare an empty contract in any mode: over no partition its table is refused as
    over one."""
    refusal = "no column to read: a contract without columns serves the attributes only"
    for source in (sources.catalogue, bare):
        inputs = bundle(sources)
        inputs[CATALOGUE] = Bare(reader="basins-sparse", source=str(source), access=AccessMode.TABLE)
        with pytest.raises(ReaderError) as caught:
            run(workflow(inputs, tmp_path / "out"), Asker(lambda resources: resources.table(CATALOGUE)))
        assert str(caught.value) == f"source={source} batch=0 rows=0-?: {refusal}"


def test_an_accepting_reader_still_needs_a_file(tmp_path: Path) -> None:
    out = tmp_path / "out"
    absent = tmp_path / "absent.npz"
    with pytest.raises(ReaderError) as caught:
        run(workflow({READINGS: resource("basins-sparse", absent, READINGS_COLUMNS, AccessMode.STREAM)}, out), Teller())
    assert str(caught.value) == f"source={absent} batch=0 rows=0-?: source not found: no file to read"
    assert published(out) == []


@pytest.mark.parametrize("name", [READINGS, CATALOGUE, GAUGES], ids=["stream", "table", "lookup"])
def test_a_reader_that_does_not_opt_in_keeps_the_refusal(
    tmp_path: Path, sources: Sources, bare: Path, name: str
) -> None:
    out = tmp_path / "out"
    with pytest.raises(ReaderError) as caught:
        run(replaced(workflow(bundle(sources), out), name, source=str(bare)), Recorder())
    assert str(caught.value) == f"source={bare} batch=0 rows=0-?: no partition to read"
    assert published(out) == []


# --- labels and locations ---


def test_reads_stamp_their_own_labels(sources: Sources, ledger: Ledger) -> None:
    ledger.unit_rows = 2
    reader = counted_reader(sources.readings)
    pairs = list(zip(reader.read_partition("north"), reader.read_partition("south"), strict=False))
    assert len(pairs) == 2 and all((one.partition, other.partition) == ("north", "south") for one, other in pairs)
    stream = reader.batches()
    first = next(stream)
    inner = list(reader.read_partition("south"))
    rest = list(stream)
    assert first.partition == "north" and {batch.partition for batch in inner} == {"south"}
    assert [batch.partition for batch in rest] == ["north"] * 3 + ["south"] * 2


def test_a_second_read_in_a_session_is_refused(sources: Sources, ledger: Ledger) -> None:
    ledger.unit_rows = 2
    reader = counted_reader(sources.readings)
    source = str(sources.readings)
    with reader.session(retain=True):
        first = reader.read_partition("north")
        assert next(first)["day"].tolist() == as_contract(READINGS_DATA["north"])["day"][:2].tolist()
        with pytest.raises(ValueError, match="a reader in a session serves one read at a time"):
            next(reader.read_partition("south"))
        assert reader.location == Location(source, 0, 0, partition="north")
        second = next(first)
        assert second["day"].tolist() == as_contract(READINGS_DATA["north"])["day"][2:4].tolist()
        assert reader.location == Location(source, 1, 2, partition="north")
        with pytest.raises(ValueError, match="serves one read at a time"):
            list(reader.batches())
        assert sum(batch.rows for batch in first) == 3
        assert len(list(reader.read_partition("south"))) == 2


@pytest.mark.parametrize("how", ["stream", "read_partition"])
@pytest.mark.parametrize("label", LABELS)
def test_a_missing_column_is_located_in_its_partition(tmp_path: Path, label: Partition, how: str) -> None:
    partitions = {name: dict(arrays) for name, arrays in READINGS_DATA.items()}
    del partitions[label]["low"]
    path = write_archive(tmp_path / "readings.npz", partitions)
    reader = build_reader(resource("basins", path, READINGS_COLUMNS, AccessMode.STREAM), BATCH_ROWS)
    with pytest.raises(ReaderError) as caught:
        list(reader.batches() if how == "stream" else reader.read_partition(label))
    assert (
        str(caught.value)
        == f"source={path} partition={label} batch=0 rows=0-? column=low: the source has no such column"
    )


def test_rows_are_counted_within_their_partition(sources: Sources, ledger: Ledger) -> None:
    ledger.unit_rows = 2
    ledger.bad.add((sources.readings, "south", 1))
    with pytest.raises(ContractError) as caught:
        list(counted_reader(sources.readings).batches())
    assert caught.value.location == Location(str(sources.readings), 1, 2, 3, "day", "south")


def test_a_flat_source_is_located_as_before(tmp_path: Path) -> None:
    path = write_archive(tmp_path / "catalogue.npz", {FLAT_PARTITION: {"area": np.zeros(2)}})
    reader = build_reader(resource("basins", path, CATALOGUE_COLUMNS, AccessMode.TABLE), BATCH_ROWS)
    with pytest.raises(ReaderError) as caught:
        list(reader.batches())
    assert str(caught.value) == f"source={path} batch=0 rows=0-? column=name: the source has no such column"


# --- refusals ---

EMPTY_NAME = ("inputs.", "a resource name cannot be empty")


@pytest.mark.parametrize(
    ("edit", "path", "message"),
    [
        (lambda inputs: {}, "inputs", "a task reads at least one resource"),
        (lambda inputs: {**inputs, "": inputs[GAUGES]}, *EMPTY_NAME),
        (
            lambda inputs: {**inputs, "a.b": inputs[GAUGES]},
            "inputs.a.b",
            "resource name 'a.b' holds '.': a name is one path segment",
        ),
        (
            lambda inputs: {**inputs, 1: inputs[GAUGES]},
            "inputs.1",
            "resource name 1 is not a str: a name is one path segment",
        ),
        (
            lambda inputs: {name: item for name, item in inputs.items() if name != READINGS},
            "inputs",
            "a task is driven by one resource: none has access stream or random",
        ),
        (
            lambda inputs: {**inputs, "zeta": inputs[READINGS]},
            "inputs.zeta.access",
            "a task streams one resource: 'readings' already does",
        ),
        (
            lambda inputs: {**inputs, "stream": inputs[GAUGES]},
            "inputs.stream",
            "resource name 'stream' is the manifest's own section",
        ),
        (
            lambda inputs: {**inputs, GAUGES: inputs[GAUGES].model_copy(update={"rules": RULES[:1]})},
            "inputs.gauges.rules",
            "rules bind to the streamed resource",
        ),
    ],
)
def test_a_bundle_run_task_refuses(
    tmp_path: Path,
    sources: Sources,
    edit: Callable[[dict[str, Resource]], dict[str, Resource]],
    path: str,
    message: str,
) -> None:
    out = tmp_path / "out"
    root = workflow(bundle(sources), out)
    with pytest.raises(ConfigError) as caught:
        run(root.model_copy(update={"inputs": edit(dict(root.inputs))}), Collector())
    assert str(caught.value) == f"{path}: {message}"
    assert published(out) == []


def test_an_empty_name_is_located_in_the_file_that_set_it(tmp_path: Path, sources: Sources) -> None:
    data = base_config(sources, tmp_path / "out")
    data["inputs"][""] = copy.deepcopy(data["inputs"][GAUGES])  # apart: one mapping would be written as an alias
    config = write_yaml(tmp_path / "base.yaml", data)
    overlay = write_yaml(tmp_path / "overlay.yaml", {"inputs": {GAUGES: {"source": str(sources.gauges)}}})
    with pytest.raises(ConfigError) as caught:
        load_config(BasinsWorkflow, config, [overlay], [])
    assert str(caught.value) == f"{config}: {EMPTY_NAME[0]}: {EMPTY_NAME[1]}"


def test_a_bundle_load_config_refuses(tmp_path: Path, sources: Sources) -> None:
    config = write_yaml(tmp_path / "base.yaml", base_config(sources, tmp_path / "out"))
    second = write_yaml(tmp_path / "second.yaml", {"inputs": {STATION: {"access": "stream"}}})
    with pytest.raises(ConfigError) as caught:
        load_config(BasinsWorkflow, config, [second], [])
    assert str(caught.value) == f"{second}: inputs.station.access: a task streams one resource: 'readings' already does"
    none = write_yaml(tmp_path / "none.yaml", {"inputs": {READINGS: {"access": "lookup", "rules": []}}})
    with pytest.raises(ConfigError) as caught:
        load_config(BasinsWorkflow, config, [none], [])
    assert str(caught.value) == f"{none}: inputs: a task is driven by one resource: none has access stream or random"


def load_error(model: type[Frozen], config: Path, overlays: Sequence[Path] = (), sets: Sequence[str] = ()) -> str:
    """The text of the `ConfigError` that loading `config` as the root `model` raises."""
    with pytest.raises(ConfigError) as caught:
        load_config(model, config, overlays, sets)
    return str(caught.value)


def station_config(tmp_path: Path, sources: Sources, **station: Any) -> Path:
    """The sample's configuration file, its station resource without `columns` and updated by `station`."""
    data = base_config(sources, tmp_path / "out")
    del data["inputs"][STATION]["columns"]
    data["inputs"][STATION].update(station)
    return write_yaml(tmp_path / "base.yaml", data)


def test_an_attrs_resource_without_columns_reads_its_attributes(tmp_path: Path, sources: Sources) -> None:
    root = load_config(BasinsWorkflow, station_config(tmp_path, sources), [], [])
    station = root.inputs[STATION]
    assert station.columns == ()
    assert Resource.model_validate(station.model_dump(mode="json")) == station  # the empty contract left out
    recorder = Recorder()
    manifest = run(root, recorder)
    assert recorder.attrs == ATTRIBUTES
    assert "columns" not in manifest.sections[STATION]


def test_an_empty_contract_reads_the_attributes_and_no_row(tmp_path: Path, sources: Sources) -> None:
    station = load_config(BasinsWorkflow, station_config(tmp_path, sources), [], []).inputs[STATION]
    reader = build_reader(station, BATCH_ROWS)
    refusal = "no column to read: a contract without columns serves the attributes only"
    for read in (reader.batches, partial(reader.read_partition, FLAT_PARTITION)):
        with pytest.raises(ReaderError) as caught:
            next(read())
        assert str(caught.value) == f"source={sources.station} batch=0 rows=0-?: {refusal}"
    assert reader.attrs() == ATTRIBUTES


@pytest.mark.parametrize("access", ["stream", "table", "lookup", "random"])
def test_a_resource_of_another_mode_without_columns_is_refused(tmp_path: Path, sources: Sources, access: str) -> None:
    config = station_config(tmp_path, sources, access=access)
    assert load_error(BasinsWorkflow, config) == "merged config: inputs.station.columns: Field required"


@pytest.mark.parametrize("access", [mode.value for mode in AccessMode])
def test_an_empty_contract_is_refused_in_every_mode(tmp_path: Path, sources: Sources, access: str) -> None:
    config = station_config(tmp_path, sources, access=access, columns=[])
    message = "Tuple should have at least 1 item after validation, not 0"
    assert load_error(BasinsWorkflow, config) == f"{config}: inputs.station.columns: {message}"
    with pytest.raises(ValidationError, match=message):
        Resource(reader="npy", source="up1/readings", columns=(), access=AccessMode(access))


def test_a_resource_stating_its_columns_hashes_as_before() -> None:
    """The literals were printed before an `attrs` resource could omit its columns."""
    columns = (Column(name="day", dtype=Dtype.INT64, role=Role.TIME),)
    hashes = {
        access: Resource(reader="npy", source="up1/readings", columns=columns, access=access).content_hash
        for access in (AccessMode.STREAM, AccessMode.ATTRS)
    }
    assert hashes == {
        AccessMode.STREAM: "c90990ef75d3408ad3bb004d6314ab4b5a0b3d7ff085a1314e4b10d22771723b",
        AccessMode.ATTRS: "3942a2d3392b71c6151b63500149b262550d5bbba8728dd352e1f7bf24859bd1",
    }


def test_a_reader_finding_its_files_by_column_name_needs_the_columns(tmp_path: Path, sources: Sources) -> None:
    """The documented limit: `npy` keeps the files its contract names, so an empty contract finds none."""
    directory = tmp_path / "station"
    directory.mkdir()
    np.save(directory / "area.npy", np.ones(1))
    station = Resource.model_validate({"reader": "npy", "source": str(directory), "access": "attrs"})
    out = tmp_path / "out"
    with pytest.raises(ReaderError) as caught:
        run(workflow({READINGS: bundle(sources)[READINGS], STATION: station}, out), Collector())
    assert str(caught.value) == f"source={directory} batch=0 rows=0-?: source not found: no file to read"
    assert published(out) == []


UNREAD = {"reader": "npy", "source": "up1/readings", "access": "attrs"}  # an `attrs` resource without `columns`
DAY_COLUMNS = (Column(name="day", dtype=Dtype.INT64, role=Role.TIME),)


@pytest.mark.parametrize("access", [mode.value for mode in AccessMode])
def test_a_resource_stating_its_columns_reads_strict_json(access: str) -> None:
    """A validator of the input would hand the strict fields Python objects, whose lists and strings they refuse."""
    section = {**UNREAD, "access": access, "columns": [{"name": "day", "dtype": "int64", "role": "time"}]}
    stated = Resource(reader="npy", source="up1/readings", columns=DAY_COLUMNS, access=AccessMode(access))
    assert Resource.model_validate_json(json.dumps(section), strict=True) == stated


def test_a_typed_call_may_omit_the_columns_of_an_attrs_resource_only() -> None:
    """No type checker flags the other modes: `columns` has a default, refused when the call runs."""
    assert Resource(reader="npy", source="up1/readings", access=AccessMode.ATTRS) == Resource.model_validate(UNREAD)
    with pytest.raises(ValidationError) as caught:
        Resource(reader="npy", source="up1/readings", access=AccessMode.STREAM)
    stated = {**UNREAD, "access": AccessMode.STREAM}
    assert caught.value.errors(include_url=False) == [
        {"type": "missing", "loc": ("columns",), "msg": "Field required", "input": stated}
    ]


class Defaulted(Resource):
    """A subclass stating its contract as a default."""

    columns: tuple[Column, ...] = DAY_COLUMNS


class Produced(Resource):
    """The same through a default factory."""

    columns: tuple[Column, ...] = Field(default_factory=lambda: DAY_COLUMNS)


class Reused(Resource):
    """The same, the default added to the parent's own declaration."""

    columns: Annotated[tuple[Column, ...], Resource.model_fields["columns"]] = DAY_COLUMNS


class Aliased(Resource):
    """A subclass reading its contract under another name."""

    columns: tuple[Column, ...] = Field(alias="contract", min_length=1)


class Renamed(Resource):
    """The same through an alias generator, which renames the inherited field."""

    model_config = ConfigDict(alias_generator=lambda name: "contract" if name == "columns" else name)


class Required(Resource):
    """A subclass requiring a contract in a field of its own."""

    columns: tuple[Column, ...] = Field(min_length=1, description="what the station logs")


class Named(Resource):
    """A subclass whose contract lists its columns by name, an empty one passed on."""

    @field_validator("columns", mode="before")
    @classmethod
    def _values(cls, names: Any) -> Any:
        return [{"name": name, "dtype": "int64", "role": "value"} for name in names] or names


class Cased(Resource):
    """A subclass whose keys are in camel case, which leaves `columns` its name."""

    model_config = ConfigDict(alias_generator=to_camel)


class Checked(Resource):
    """A subclass whose configuration validates its defaults."""

    model_config = ConfigDict(validate_default=True)


class Worded(Resource):
    """A subclass read by its attributes only, its mode typed as text."""

    access: Literal["attrs"] = "attrs"  # type: ignore[assignment]


class Trimmed(Resource):
    """A subclass whose validator drops the time columns it is given."""

    @field_validator("columns")
    @classmethod
    def _untimed(cls, columns: tuple[Column, ...]) -> tuple[Column, ...]:
        return tuple(column for column in columns if column.role is not Role.TIME)


class Bare(Resource):
    """A subclass whose own field is an empty contract by default."""

    columns: tuple[Column, ...] = ()


class Columnless(Resource):
    """A subclass whose contract is a class variable, empty."""

    columns: ClassVar[tuple[Column, ...]] = ()  # type: ignore[misc]


class Tagged(Defaulted):
    """A subclass told from a plain resource by a setting of its own."""

    network: str


class Logged(Frozen):
    """A project's own section, which names no column."""

    reader: str
    source: str
    access: Literal["attrs"]


class Stationed[R: Resource](Frozen):
    """A root whose station is a resource of type `R`."""

    station: R


@pytest.mark.parametrize(
    ("subclass", "stated"),
    [
        (Defaulted, {}),
        (Produced, {}),
        (Reused, {}),
        (Aliased, {"contract": DAY_COLUMNS}),
        (Renamed, {"contract": DAY_COLUMNS}),
    ],
    ids=["default", "default-factory", "default-of-the-parents-field", "alias", "alias-generator"],
)
@pytest.mark.parametrize("access", ["attrs", "stream"])
def test_a_subclass_declaring_its_columns_hashes_as_a_resource_stating_them(
    subclass: type[Resource], stated: dict[str, Any], access: str
) -> None:
    section = {**UNREAD, "access": access}
    station = subclass.model_validate({**section, **stated})
    assert station.columns == DAY_COLUMNS
    assert station.content_hash == Resource.model_validate({**section, "columns": DAY_COLUMNS}).content_hash


def test_a_subclass_with_a_default_contract_runs_as_a_resource_stating_it(tmp_path: Path, sources: Sources) -> None:
    """`npy` finds its files by column name, so a run over an emptied contract finds none; the key is the stated
    contract's, so the second run reuses the first one's target."""
    directory = tmp_path / "station"
    directory.mkdir()
    np.save(directory / "day.npy", np.arange(3))
    section = {**UNREAD, "source": str(directory)}
    config = write_yaml(tmp_path / "base.yaml", {"station": section})
    defaulted = load_config(Stationed[Defaulted], config, [], []).station
    stated = Resource.model_validate({**section, "columns": DAY_COLUMNS})
    first, second = (
        run(workflow({READINGS: bundle(sources)[READINGS], STATION: station}, tmp_path / "out"), Collector())
        for station in (defaulted, stated)
    )
    assert first.built and not second.built
    assert second.key == first.key


@pytest.mark.parametrize(
    ("root", "missing"), [(Stationed[Required], "columns"), (Stationed[Aliased], "contract")], ids=["required", "alias"]
)
def test_a_subclass_requiring_its_own_columns_refuses_their_omission(
    tmp_path: Path, root: type[Frozen], missing: str
) -> None:
    config = write_yaml(tmp_path / "base.yaml", {"station": UNREAD})
    assert load_error(root, config) == f"merged config: station.{missing}: Field required"


def test_a_subclass_may_make_its_columns_a_class_variable() -> None:
    class Fixed(Resource):  # defined here: a validator bound to the field it drops would refuse the class itself
        columns: ClassVar[tuple[Column, ...]] = DAY_COLUMNS  # type: ignore[misc]

    station: Resource = Fixed.model_validate(UNREAD)
    assert station.columns == DAY_COLUMNS


@pytest.mark.parametrize(
    "subclass",
    [Cased, Renamed, Named, Checked, Worded],
    ids=["same-name", "alias-generator", "own-validator", "validated-defaults", "text-access"],
)
def test_a_subclass_keeping_the_field_may_omit_its_columns(subclass: type[Resource]) -> None:
    station = subclass.model_validate(UNREAD)
    assert station.columns == ()
    assert subclass.model_validate(station.model_dump(mode="json")) == station


@pytest.mark.parametrize(
    ("root", "missing"),
    [(Stationed[Cased], "columns"), (Stationed[Renamed], "contract"), (Stationed[Checked], "columns")],
    ids=["same-name", "alias-generator", "validated-defaults"],
)
def test_a_subclass_keeping_the_field_requires_it_in_another_mode(
    tmp_path: Path, root: type[Frozen], missing: str
) -> None:
    config = write_yaml(tmp_path / "base.yaml", {"station": {**UNREAD, "access": "stream"}})
    assert load_error(root, config) == f"merged config: station.{missing}: Field required"


@pytest.mark.parametrize("subclass", [Bare, Columnless], ids=["default", "class-variable"])
def test_a_subclass_declaring_an_empty_contract_keeps_it_in_another_mode(subclass: type[Resource]) -> None:
    assert subclass.model_validate({**UNREAD, "access": "stream"}).columns == ()


def test_a_stated_contract_a_subclass_empties_is_not_missing() -> None:
    assert Trimmed.model_validate({**UNREAD, "access": "stream", "columns": DAY_COLUMNS}).columns == ()


def test_a_setting_of_its_own_tells_a_subclass_from_a_resource() -> None:
    """docs/library.md, "Resources and access modes": in a union of the two, `Resource` accepts the omission too."""
    either: TypeAdapter[Resource] = TypeAdapter(Resource | Tagged)
    tagged = either.validate_python({**UNREAD, "network": "coast"})
    assert isinstance(tagged, Tagged) and tagged.columns == DAY_COLUMNS
    assert either.validate_python(UNREAD) == Resource.model_validate(UNREAD)


# A type adapter for each order: Pydantic caches a generic model by its union's members, whatever their order.
@pytest.mark.parametrize("either", [Resource | Logged, Logged | Resource], ids=["last", "first"])
def test_an_omitted_contract_leaves_a_union_to_the_projects_own_section(either: Any) -> None:
    assert type(TypeAdapter(either).validate_python(UNREAD)) is Logged


@pytest.mark.parametrize(
    ("either", "chosen"),
    [
        (Defaulted | Resource, Defaulted),
        (Resource | Defaulted, Resource),
        (Annotated[Logged | Resource, Field(union_mode="left_to_right")], Logged),
        (Annotated[Resource | Logged, Field(union_mode="left_to_right")], Resource),
    ],
    ids=["subclass-first", "subclass-last", "own-section-first-left-to-right", "own-section-last-left-to-right"],
)
def test_of_two_types_fitting_an_omitted_contract_alike_a_union_takes_the_first(
    either: Any, chosen: type[Frozen]
) -> None:
    """docs/library.md, "Resources and access modes": a project lists its own type before `Resource`."""
    assert type(TypeAdapter(either).validate_python(UNREAD)) is chosen


class SharedRoot(Frozen):
    """A root whose resource is a top-level field of its own, as resources several tasks share are."""

    shared: Resource


def test_a_top_level_resource_with_rules_off_the_stream_is_refused_at_load(tmp_path: Path, sources: Sources) -> None:
    section = bundle(sources)[GAUGES].model_dump(mode="json", exclude_defaults=True)
    config = write_yaml(tmp_path / "shared.yaml", {"shared": {**section, "rules": [dict(RULES[0])]}})
    with pytest.raises(ConfigError) as caught:
        load_config(SharedRoot, config, [], [])
    assert str(caught.value) == f"{config}: shared.rules: rules bind to the streamed resource"


class Section(Frozen):
    """One task's section of a root of several tasks: its bundle, and a setting of its own."""

    summary: dict[str, Resource]
    note: str


class Loose(Frozen):
    """A section whose mapping is not typed as resources."""

    summary: dict[str, Any]


class Listed(Frozen):
    """A section holding its bundles in a list."""

    summaries: tuple[dict[str, Resource], ...]


class Counted(Frozen):
    """A section naming its resources by number."""

    counts: dict[int, Resource]


class Lone[S: Frozen](Frozen):
    """A section holding one section of type `S`, in no mapping."""

    held: S


class Mixed(Frozen):
    """A section whose mapping holds a resource beside a section of another type."""

    parts: dict[str, Resource | LoggingSection]


class Pool(RootModel[dict[str, Resource]]):
    """A bundle wrapped in a root model, whose value sits at the model's own path."""


class Pooled(Frozen):
    pool: Pool


class Open(Frozen):
    """A section whose undeclared keys each hold a bundle, typed in Pydantic's documented form."""

    model_config = ConfigDict(extra="allow")
    __pydantic_extra__: dict[str, dict[str, Resource]] = Field(init=False)


class Nested[S: Frozen](Frozen):
    """A root whose section `tasks` nests a bundle."""

    tasks: S


class Tasks(Frozen):
    """A root of several tasks, each section under its task's name."""

    tasks: dict[str, Section]


def one_task(sources: Sources, **readings: Any) -> dict[str, Any]:
    """The sample's readings, updated by `readings`, and its gauges, as a file holds them: one task's bundle."""
    inputs = base_config(sources, Path("out"))["inputs"]
    return {READINGS: {**inputs[READINGS], **readings}, GAUGES: inputs[GAUGES]}


@pytest.mark.parametrize(
    ("model", "wrap", "at"),
    [
        (Nested[Section], lambda bundle: {"tasks": {"summary": bundle, "note": "x"}}, "tasks.summary"),
        (Tasks, lambda bundle: {"tasks": {"day": {"summary": bundle, "note": "x"}}}, "tasks.day.summary"),
        (Nested[Pooled], lambda bundle: {"tasks": {"pool": bundle}}, "tasks.pool"),
        (Pooled, lambda bundle: {"pool": bundle}, "pool"),
        (Nested[Open], lambda bundle: {"tasks": {"more": bundle}}, "tasks.more"),
    ],
    ids=["field", "mapping-of-sections", "nested-root-model", "top-level-root-model", "typed-extras"],
)
def test_a_bundle_wherever_it_nests_is_built_at_load(
    tmp_path: Path, sources: Sources, model: type[Frozen], wrap: Callable[[dict[str, Any]], dict[str, Any]], at: str
) -> None:
    config = write_yaml(tmp_path / "base.yaml", wrap(one_task(sources, reader="absent")))
    located = f"{config}: {at}.{READINGS}.reader: unknown reader 'absent'; registered readers: "
    assert load_error(model, config).startswith(located)


def test_a_nested_bundle_without_a_driver_is_refused_at_load(tmp_path: Path, sources: Sources) -> None:
    data = {"tasks": {"summary": one_task(sources, access="lookup"), "note": "x"}}
    config = write_yaml(tmp_path / "base.yaml", data)
    message = "a task is driven by one resource: none has access stream or random"
    assert load_error(Nested[Section], config) == f"{config}: tasks.summary: {message}"


def test_a_valid_nested_bundle_loads(tmp_path: Path, sources: Sources) -> None:
    config = write_yaml(tmp_path / "base.yaml", {"tasks": {"summary": one_task(sources), "note": "x"}})
    built = bundle(sources)
    root = load_config(Nested[Section], config, [], [])
    assert root.tasks.summary == {READINGS: built[READINGS], GAUGES: built[GAUGES]}


def test_a_valid_bundle_in_a_root_model_loads(tmp_path: Path, sources: Sources) -> None:
    config = write_yaml(tmp_path / "base.yaml", {"pool": one_task(sources)})
    built = bundle(sources)
    assert load_config(Pooled, config, [], []).pool.root == {READINGS: built[READINGS], GAUGES: built[GAUGES]}


class Retired(Frozen):
    """A section whose bundle sits under a deprecated field."""

    summary: dict[str, Resource] = Field(deprecated="name the bundle `daily`")


def test_a_deprecated_field_of_a_section_is_checked_without_a_warning(tmp_path: Path, sources: Sources) -> None:
    valid = write_yaml(tmp_path / "valid.yaml", {"tasks": {"summary": one_task(sources)}})
    refused = write_yaml(tmp_path / "refused.yaml", {"tasks": {"summary": one_task(sources, reader="absent")}})
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        load_config(Nested[Retired], valid, [], [])
        error = load_error(Nested[Retired], refused)
    located = f"{refused}: tasks.summary.{READINGS}.reader: unknown reader 'absent'; registered readers: "
    assert error.startswith(located)


class Computed(Frozen):
    """A section whose validator reads a property, which the instance then keeps beside its fields."""

    summary: dict[str, Resource]

    @cached_property
    def looked_up(self) -> dict[str, Resource]:
        return {name: resource for name, resource in self.summary.items() if resource.access is AccessMode.LOOKUP}

    @model_validator(mode="after")
    def _looks_up(self) -> Self:
        if not self.looked_up:
            raise ValueError("a summary looks up at least one resource")
        return self


def test_a_property_a_section_keeps_is_no_bundle(tmp_path: Path, sources: Sources) -> None:
    config = write_yaml(tmp_path / "base.yaml", {"tasks": {"summary": one_task(sources)}})
    section = load_config(Nested[Computed], config, [], []).tasks
    assert section.looked_up == {GAUGES: bundle(sources)[GAUGES]}  # as a bundle, refused for want of a driver


class Grouped(Frozen):
    """A root whose validator reads its resources grouped by access mode, a property the root then keeps beside its
    fields and yields with them."""

    flows: Resource
    gauges: Resource
    limits: Resource

    @cached_property
    def by_mode(self) -> dict[AccessMode, dict[str, Resource]]:
        named = {"flows": self.flows, "gauges": self.gauges, "limits": self.limits}
        return {
            mode: {name: item for name, item in named.items() if item.access is mode}
            for mode in sorted({item.access for item in named.values()})
        }

    @model_validator(mode="after")
    def _streams_one(self) -> Self:
        if len(self.by_mode[AccessMode.STREAM]) != 1:
            raise ValueError("a task streams one resource")
        return self


def test_a_property_a_root_keeps_is_not_searched_for_bundles(tmp_path: Path, sources: Sources) -> None:
    inputs = base_config(sources, tmp_path / "out")["inputs"]
    named = {"flows": inputs[READINGS], "gauges": inputs[GAUGES], "limits": inputs[CATALOGUE]}
    root = load_config(Grouped, write_yaml(tmp_path / "base.yaml", named), [], [])
    assert {mode.value: list(group) for mode, group in root.by_mode.items()} == {
        "lookup": ["gauges"],  # as a bundle, refused for want of a driver, as the next one would be
        "stream": ["flows"],
        "table": ["limits"],
    }


def test_a_flat_mapping_a_root_keeps_as_a_property_is_checked_as_a_field(tmp_path: Path, sources: Sources) -> None:
    """The root yields it with its fields, each checked to one level."""
    config = write_yaml(tmp_path / "base.yaml", {"summary": one_task(sources)})
    message = "a task is driven by one resource: none has access stream or random"
    assert load_error(Computed, config) == f"merged config: looked_up: {message}"


class Linked(Frozen):
    """A section that keeps what a validator links it to."""

    summary: dict[str, Resource]
    links: Any = None


class Linking(Frozen):
    """A root whose validator links its first section to the root and to itself."""

    day: Linked
    night: Section

    @model_validator(mode="after")
    def _links(self) -> Self:
        object.__setattr__(self.day, "links", {"root": self, "section": self.day})
        return self


def test_a_section_linked_to_the_root_holding_it_is_searched_once(tmp_path: Path, sources: Sources) -> None:
    data: dict[str, Any] = {
        "day": {"summary": one_task(sources)},
        "night": {"summary": one_task(sources), "note": "x"},
    }
    root = load_config(Linking, write_yaml(tmp_path / "valid.yaml", data), [], [])
    assert root.day.links == {"root": root, "section": root.day}
    data["night"]["summary"] = one_task(sources, reader="absent")
    config = write_yaml(tmp_path / "refused.yaml", data)
    located = f"{config}: night.summary.{READINGS}.reader: unknown reader 'absent'; "  # not below `day.links.root`
    assert load_error(Linking, config).startswith(located)


class Shared(Frozen):
    """A root of a task's section and a resource several tasks share."""

    tasks: Section
    shared: Resource


def test_a_fields_own_error_is_reported_before_a_nested_one(tmp_path: Path, sources: Sources) -> None:
    summary = one_task(sources, reader="absent")
    data = {"tasks": {"summary": summary, "note": "x"}, "shared": {**summary[READINGS], "reader": "missing"}}
    config = write_yaml(tmp_path / "base.yaml", data)
    assert load_error(Shared, config).startswith(f"{config}: shared.reader: unknown reader 'missing'; ")


def test_a_nested_mapping_typed_any_is_no_bundle(tmp_path: Path, sources: Sources) -> None:
    summary = one_task(sources, reader="absent", access="lookup")  # as a bundle, refused for either
    config = write_yaml(tmp_path / "base.yaml", {"tasks": {"summary": summary}})
    assert load_config(Nested[Loose], config, [], []).tasks.summary == summary


def test_a_bundle_in_a_list_is_not_checked_at_load(tmp_path: Path, sources: Sources) -> None:
    """docs/library.md, "A project's configuration": a nested bundle is found through a section's fields and mappings
    "but never a list", so this one is checked where it runs."""
    config = write_yaml(tmp_path / "base.yaml", {"tasks": {"summaries": [one_task(sources, reader="absent")]}})
    (summary,) = load_config(Nested[Listed], config, [], []).tasks.summaries
    assert summary[READINGS].reader == "absent"


@pytest.mark.parametrize("kind", [Resource, DatasetSection, LoggingSection])
def test_a_lone_nested_section_is_not_checked_at_load(tmp_path: Path, sources: Sources, kind: type[Frozen]) -> None:
    """docs/library.md, "A project's configuration": "a lone resource or section nested there is checked where it
    runs", though a top-level one is refused for the same name."""
    absent = one_task(sources, reader="absent")[READINGS]
    held: dict[type[Frozen], dict[str, Any]] = {
        Resource: absent,
        DatasetSection: {name: absent[name] for name in DatasetSection.model_fields if name in absent},
        LoggingSection: {"format": "absent"},
    }
    data = {"held": held[kind]}
    config = write_yaml(tmp_path / "nested.yaml", {"tasks": data})
    assert load_config(Nested[Lone[kind]], config, [], []).tasks.held == kind.model_validate(held[kind])  # type: ignore[valid-type]
    assert "unknown" in load_error(Lone[kind], write_yaml(tmp_path / "top.yaml", data))  # type: ignore[valid-type]


def test_a_nested_mapping_of_a_resource_beside_another_type_is_no_bundle(tmp_path: Path, sources: Sources) -> None:
    parts = {READINGS: one_task(sources, reader="absent")[READINGS], "logging": {"level": "INFO"}}
    config = write_yaml(tmp_path / "base.yaml", {"tasks": {"parts": parts}})
    loaded = load_config(Nested[Mixed], config, [], []).tasks.parts
    assert {name: type(part) for name, part in loaded.items()} == {READINGS: Resource, "logging": LoggingSection}


def test_a_nested_resource_named_by_number_is_refused_at_load(tmp_path: Path, sources: Sources) -> None:
    config = write_yaml(tmp_path / "base.yaml", {"tasks": {"counts": {1: one_task(sources)[READINGS]}}})
    message = "resource name 1 is not a str: a name is one path segment"
    assert load_error(Nested[Counted], config) == f"{config}: tasks.counts.1: {message}"


def aliased_config(tmp_path: Path, sources: Sources) -> Path:
    """The sample's configuration file, its gauges read by a fifth resource too, `spare`, one mapping through a YAML
    anchor."""
    data = base_config(sources, tmp_path / "out")
    data["inputs"]["spare"] = data["inputs"][GAUGES]
    return write_yaml(tmp_path / "base.yaml", data)


@pytest.mark.parametrize("alias", ["spare", GAUGES])
def test_an_overlay_into_a_shared_resource_is_named_at_every_alias(
    tmp_path: Path, sources: Sources, alias: str
) -> None:
    overlay = write_yaml(tmp_path / "overlay.yaml", {"inputs": {alias: {"reader": "absent"}}})
    error = load_error(BasinsWorkflow, aliased_config(tmp_path, sources), [overlay])
    located = f"{overlay}: inputs.gauges.reader: unknown reader 'absent'; registered readers: "
    assert error.startswith(located)  # at `gauges`, built before `spare`, whichever alias the overlay names


def test_a_set_into_a_shared_resource_is_named_at_every_alias(tmp_path: Path, sources: Sources) -> None:
    error = load_error(BasinsWorkflow, aliased_config(tmp_path, sources), sets=["inputs.spare.options.bad=1"])
    assert error == "--set: inputs.gauges.options.bad: Extra inputs are not permitted"


def test_a_valid_overlay_into_a_shared_resource_changes_every_alias(tmp_path: Path, sources: Sources) -> None:
    overlay = write_yaml(tmp_path / "overlay.yaml", {"inputs": {"spare": {"access": "table"}}})
    inputs = load_config(BasinsWorkflow, aliased_config(tmp_path, sources), [overlay], []).inputs
    built = resource("basins", sources.gauges, GAUGES_COLUMNS, AccessMode.TABLE)
    assert inputs[GAUGES] == inputs["spare"] == built
    assert inputs[GAUGES].content_hash == inputs["spare"].content_hash == built.content_hash


class Templated(Frozen):
    """A root whose resource takes a column and a rule from its templates, through YAML anchors."""

    templates: dict[str, Any]
    shared: Resource


@pytest.mark.parametrize(
    ("change", "refusal"),
    [
        (
            {"day": {"nullable": True}},
            "shared.columns.0.nullable: only float columns may be nullable: NaN marks a missing value",
        ),
        ({"flat": {"columns": ["low"]}}, "shared.rules.0: a flatline rule compares two or more columns"),
    ],
    ids=["an-entry-of-the-item", "the-item-itself"],
)
def test_a_list_item_changed_through_an_anchor_names_the_overlay(
    tmp_path: Path, sources: Sources, change: dict[str, Any], refusal: str
) -> None:
    shared = base_config(sources, tmp_path / "out")["inputs"][READINGS]
    templates = {"day": shared["columns"][0], "flat": shared["rules"][0]}
    config = write_yaml(tmp_path / "base.yaml", {"templates": templates, "shared": shared})
    overlay = write_yaml(tmp_path / "overlay.yaml", {"templates": change})
    assert load_error(Templated, config, [overlay]) == f"{overlay}: {refusal}"


@pytest.mark.parametrize("name", ["stream", READINGS, CATALOGUE])
def test_a_section_named_like_a_resource_or_the_stream_is_refused(tmp_path: Path, sources: Sources, name: str) -> None:
    root = workflow(bundle(sources), tmp_path / "out")
    with pytest.raises(ValueError, match="are the manifest's own"):
        run(root, Collector(), sections={name: root.basins})


@pytest.mark.parametrize(
    ("ask", "error", "message"),
    [
        (lambda resources: resources.lookup(CATALOGUE, FLAT_PARTITION), ValueError, "is read by table, not by lookup"),
        (lambda resources: resources.table(GAUGES), ValueError, "resource 'gauges' is read by lookup, not by table"),
        (
            lambda resources: resources.attrs(READINGS),
            ValueError,
            "resource 'readings' is read by stream, not by attrs",
        ),
        (
            lambda resources: resources.partitions("absent"),
            ValueError,
            "no resource 'absent'; the task's resources: catalogue, gauges, readings, station",
        ),
        (lambda resources: resources.lookup(GAUGES, "west"), ReaderError, "no partition 'west' in the source"),
        (lambda resources: resources.lookup(GAUGES, None), ReaderError, "no partition None in the source"),
    ],
)
def test_resources_refuse(
    tmp_path: Path, sources: Sources, ask: Callable[[Resources], object], error: type[Exception], message: str
) -> None:
    out = tmp_path / "out"
    with pytest.raises(error, match=message):
        run(workflow(bundle(sources), out), Asker(ask))
    assert published(out) == []


def test_a_table_of_several_partitions_is_refused(tmp_path: Path, sources: Sources) -> None:
    inputs = bundle(sources)
    inputs[CATALOGUE] = resource("basins", sources.gauges, GAUGES_COLUMNS, AccessMode.TABLE)
    with pytest.raises(ReaderError) as caught:
        run(workflow(inputs, tmp_path / "out"), Asker(lambda resources: resources.table(CATALOGUE)))
    assert str(caught.value) == (
        f"source={sources.gauges} batch=0 rows=0-?: a table resource holds one partition; read a partitioned source by"
        " lookup"
    )


class LazyAttributes(Mapping[str, Scalar]):
    """Attributes read only when iterated, and failing then."""

    def __getitem__(self, key: str) -> Scalar:
        raise KeyError(key)

    def __iter__(self) -> Iterator[str]:
        raise OSError("the attribute store went away")

    def __len__(self) -> int:
        return 1


def refused(error: Exception) -> Callable[[], Mapping[str, Any]]:
    def attributes() -> Mapping[str, Any]:
        raise error

    return attributes


@pytest.mark.parametrize(
    ("attributes", "message"),
    [
        (lambda: {np.str_("k"): 1}, "attribute key np.str_('k') is not a str (got str_)"),
        (lambda: {"k": np.float64(1.5)}, "attribute 'k' holds a float64, not a str, int, float, bool or None"),
        (refused(KeyError("k")), "cannot read the attributes: KeyError: 'k'"),
        (LazyAttributes, "cannot read the attributes: OSError: the attribute store went away"),
    ],
)
def test_attributes_refuse(
    tmp_path: Path, ledger: Ledger, attributes: Callable[[], Mapping[str, Any]], message: str
) -> None:
    directory = write_files(tmp_path / "files", {"x": gauge_rows(2)})
    ledger.attributes = attributes
    with pytest.raises(ReaderError) as caught:
        files_reader(directory).attrs()
    assert caught.value.location == Location(str(directory), 0, 0)
    assert caught.value.message == message


def test_attributes_are_read_only_and_json_errors_located(tmp_path: Path, sources: Sources) -> None:
    reader = build_reader(bundle(sources)[STATION], BATCH_ROWS)
    attributes = reader.attrs()
    assert attributes == ATTRIBUTES
    with pytest.raises(TypeError):
        attributes["note"] = "written"  # type: ignore[index]
    broken = tmp_path / "broken.npz"
    np.savez(broken, allow_pickle=False, **{".area": np.zeros(1), "attributes": np.array("not json")})
    with pytest.raises(ReaderError, match=r"^source=.*broken\.npz batch=0 rows=0-\?: cannot read the attributes: JSON"):
        build_reader(resource("basins", broken, STATION_COLUMNS, AccessMode.ATTRS), BATCH_ROWS).attrs()


def test_a_reader_without_attributes_gives_none(tmp_path: Path) -> None:
    assert builtin_reader("parquet", write("parquet", tmp_path, mixed())).attrs() == {}


@pytest.mark.parametrize("method", ["session", "hold", "attrs", "_begin_partition", "_located"])
def test_an_override_of_a_session_final_is_refused(method: str) -> None:
    override = type("Override", (BasinsReader,), {"name": "override", method: lambda self, *args: ()})
    with pytest.raises(ValueError, match=rf"^Override must not override the final method\(s\) Reader\.{method}$"):
        register_reader(override)


def test_produce_refuses_a_resource(tmp_path: Path, sources: Sources) -> None:
    root = workflow(bundle(sources), tmp_path / "out")
    with pytest.raises(ValueError, match="run_task"):
        produce(
            task=TASK,
            root=tmp_path / "out",
            dataset=root.inputs[READINGS],
            stream=root.stream,
            sections={},
            consumer=Collector(),
        )


@pytest.mark.parametrize("task", ["", ".", "..", "a/b", "a\\b", "c:x"])
def test_a_task_that_is_not_one_plain_name_is_refused(tmp_path: Path, sources: Sources, task: str) -> None:
    with pytest.raises(ValueError, match="must be one plain name"):
        run(workflow(bundle(sources), tmp_path / "out"), Collector(), task=task)


@pytest.mark.parametrize("name", ["manifest", "report"])
def test_a_consumer_writing_dares_files_is_refused(tmp_path: Path, sources: Sources, name: str) -> None:
    class Writer(Collector):
        def finish(self, directory: Path) -> int:
            (directory / f"{name}.json").write_text("{}", encoding="utf-8")
            return super().finish(directory)

    out = tmp_path / "out"
    with pytest.raises(TargetError, match=f"the consumer wrote the {name}'s file, which is dare's$"):
        run(workflow(bundle(sources), out), Writer())
    assert published(out) == []
