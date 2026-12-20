"""A sample project on dare: its reader, its configuration sections, its consumer and its runner calls.

The source holds one compressed NumPy archive per station, each station a partition labelled by the file stem. The
project's task writes every station back as an archive of its own in the target, so a second task reads the first
one's payload through the same reader. The project imports dare only through its public API.
"""

import zipfile
from collections.abc import Generator, Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

import numpy as np
from numpy.typing import NDArray
from pydantic import Field, StrictInt

from dare import (
    Batch,
    Column,
    DatasetSection,
    Dtype,
    Frozen,
    Manifest,
    OutputsSection,
    Partition,
    PartitionedReader,
    Role,
    StreamSection,
    build_reader,
    load_config,
    produce,
    register_reader,
    require_columns,
)

SUFFIX = ".npz"
WIDENED = "count"  # stored as int32 in the source, read as the contract's int64
TASK = "stations"
SECTION = "stations"
COLUMNS = (
    Column(name="time_s", dtype=Dtype.INT64, role=Role.TIME, unit="s"),
    Column(name="count", dtype=Dtype.INT64, role=Role.VALUE),
    Column(name="level", dtype=Dtype.FLOAT32, role=Role.VALUE, nullable=True),
)


@register_reader
class StationsReader(PartitionedReader):
    """One archive per station in the source directory, labelled by its file stem; one unit per archive, so an empty
    archive is one unit without rows."""

    name = "stations"
    # EOFError: an empty file; TypeError: a stored count the widening refuses
    LIBRARY_ERRORS = (OSError, EOFError, ValueError, TypeError, zipfile.BadZipFile)

    def _find(self) -> Iterable[Path]:
        directory = Path(self.source)
        found = directory.glob(f"*{SUFFIX}", case_sensitive=True) if directory.is_dir() else ()
        return (path for path in found if path.is_file())

    def _partitions(self) -> tuple[Partition, ...]:
        return tuple(path.stem for path in self.resolve())

    def _iter_partition(self, label: Partition) -> Generator[dict[str, NDArray[Any]], None, None]:
        path = Path(self.source) / f"{label}{SUFFIX}"
        self._begin_file(path)
        with np.load(path) as archive:
            require_columns(archive.files, self.columns, self.location)
            arrays = {name: archive[name] for name in self.names}
        arrays[WIDENED] = arrays[WIDENED].astype(np.int64, casting="safe")
        yield arrays

    def widened(self) -> frozenset[str]:
        return frozenset({WIDENED})


class StationsSection(Frozen):
    """The project's own settings of its task: dare hashes them into the task's key and records them in its manifest
    (this sample's consumer copies every row and reads none of them)."""

    threshold: StrictInt = Field(ge=0)


class StationsWorkflow(Frozen):
    """The project's root: dare's dataset, stream and outputs sections beside the project's own."""

    dataset: DatasetSection
    stream: StreamSection
    outputs: OutputsSection
    stations: StationsSection


class StationsConsumer:
    """Writes one archive per station into the staging directory: a station's batches are held until a batch of another
    station arrives, or the stream ends, and its archive is opened and closed within that one call. Records every call:
    the directory and the batch, None for `finish`."""

    def __init__(self) -> None:
        self.calls: list[tuple[Path, Batch | None]] = []
        self.rows = 0
        self._held: list[Batch] = []

    def consume(self, directory: Path, batch: Batch) -> None:
        self.calls.append((directory, batch))
        if self._held and self._held[0].partition != batch.partition:
            self._write(directory)
        self._held.append(batch)

    def finish(self, directory: Path) -> int:
        self.calls.append((directory, None))
        if self._held:
            self._write(directory)
        return self.rows

    def _write(self, directory: Path) -> None:
        arrays = {name: np.concatenate([batch[name] for batch in self._held]) for name in self._held[0]}
        np.savez_compressed(directory / f"{self._held[0].partition}{SUFFIX}", allow_pickle=False, **arrays)
        self.rows += sum(batch.rows for batch in self._held)
        self._held = []


def run_task(
    root: StationsWorkflow, consumer: StationsConsumer, *, task: str = TASK, upstream: Path | None = None
) -> Manifest:
    """The project's task over the source `root` configures, or over the target of an earlier task (`upstream`)."""
    return produce(
        task=task,
        root=Path(root.outputs.root),
        dataset=root.dataset,
        stream=root.stream,
        sections={SECTION: root.stations},
        consumer=consumer,
        upstream=upstream,
    )


def run_from_files(config: Path, overlays: Sequence[Path], sets: Sequence[str], consumer: StationsConsumer) -> Manifest:
    """The project's task over the root loaded from a base file, overlays and `--set` items."""
    return run_task(load_config(StationsWorkflow, config, overlays, sets), consumer)


def write_source(directory: Path, lengths: Mapping[Partition, int]) -> Path:
    """A synthetic source in `directory`: one archive per station, `lengths[label]` rows each, `time_s` unique across
    stations, `count` stored as int32 and a NaN `level` every seventh row."""
    directory.mkdir(parents=True)
    start = 0
    for label, rows in lengths.items():
        index = np.arange(start, start + rows)
        level = (index % 11).astype(np.float32) / 4
        level[index % 7 == 0] = np.nan
        count = (index % 5).astype(np.int32)
        np.savez_compressed(directory / f"{label}{SUFFIX}", time_s=index.astype(np.int64), count=count, level=level)
        start += rows
    return directory


def read_in_child(
    dataset: DatasetSection, batch_rows: int, label: Partition
) -> list[list[tuple[Partition, dict[str, NDArray[Any]]]]]:
    """Two reads of the partition `label` by a reader this process builds from `dataset`: what a worker process runs,
    each batch as its label and its arrays."""
    reader = build_reader(dataset, batch_rows)
    return [[(batch.partition, dict(batch)) for batch in reader.read_partition(label)] for _ in range(2)]
