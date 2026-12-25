"""A project task over named resources through the public API only (`basins.py`): `run_task` with its four access modes,
its keys, manifests and upstreams; all-or-nothing publication with every held handle closed once; one listing and one
open per file, a file of several partitions and the built-in readers included; labels, located errors and the refusals a
project meets."""

import collections
import gzip
import json
import logging
import pathlib
import shutil
import threading
from collections.abc import Callable, Collection, Generator, Iterator, Mapping
from functools import partial
from pathlib import Path, PurePath
from typing import Any, NamedTuple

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
    """What the counted readers did in one test, and the faults the test sets up: every handle they opened, their
    listings per source, a close failing per file, the rows per unit (0: one unit per partition), a unit failing to
    read or breaking the contract (by file, label and index; the label None and index 0 for the attributes), a failure
    of the conversion and of a reader's own cleanup, the attributes a files reader returns, and one pause."""

    def __init__(self) -> None:
        self.handles: list[Handle] = []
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

    def open_now(self, paths: Collection[Path]) -> int:
        """The handles of `paths` opened and not yet closed."""
        return sum(handle.closes == 0 for handle in self.handles if handle.path in paths)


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
    upstream: Path | None = None,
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


def bounded[T](call: Callable[[], T]) -> T:
    """`call()` in a daemon thread joined within `BOUND_S`: its result, or its exception raised here. A call still
    running at the bound, such as a session's end that waits, fails the test instead of hanging the suite."""
    results: list[T] = []
    raised: list[BaseException] = []

    def target() -> None:
        try:
            results.append(call())
        except BaseException as exc:  # handed to the calling test, which asserts on it
            raised.append(exc)

    thread = threading.Thread(target=target, daemon=True)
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
    units: list[str] = []
    convert = type(reader)._to_arrays

    def recorded(self: Reader, item: Any, location: Location) -> Mapping[str, NDArray[Any]]:
        units.append(threading.current_thread().name)
        return convert(self, item, location)

    monkeypatch.setattr(type(reader), "_to_arrays", recorded)
    section = Resource(
        reader=fmt,
        source=str(source),
        options={**OPTIONS.get(fmt, {}), **options},
        columns=MIXED_COLUMNS,
        access=AccessMode.STREAM,
    )
    received: dict[int, list[Batch]] = {}
    for prefetch in (0, 2):
        spy = spied(monkeypatch, fmt)
        units.clear()
        collector = Watcher()
        run_task(
            task="builtin",
            root=tmp_path / f"out{prefetch}",
            inputs={"data": section},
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
    data["inputs"][""] = data["inputs"][GAUGES]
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


class SharedRoot(Frozen):
    """A root whose resource is a top-level field of its own, as resources several tasks share are."""

    shared: Resource


def test_a_top_level_resource_with_rules_off_the_stream_is_refused_at_load(tmp_path: Path, sources: Sources) -> None:
    section = bundle(sources)[GAUGES].model_dump(mode="json", exclude_defaults=True)
    config = write_yaml(tmp_path / "shared.yaml", {"shared": {**section, "rules": [dict(RULES[0])]}})
    with pytest.raises(ConfigError) as caught:
        load_config(SharedRoot, config, [], [])
    assert str(caught.value) == f"{config}: shared.rules: rules bind to the streamed resource"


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
