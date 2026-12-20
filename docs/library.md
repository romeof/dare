# DARE as a library

A project uses DARE by writing three things: a reader for its source, the configuration sections of its own tasks and a
consumer that writes each task's payload. DARE does the rest: it loads and validates the configuration, reads every
batch through the reader and checks it against the data contract, streams the batches partition by partition, and
publishes the payload all or nothing under a key, with a manifest. [The sample project](#the-sample-project) below is
complete; `dev/tests/test_project.py` runs it.

## The public API

A project imports `dare` and nothing below it: every name it needs is in `dare.__all__`.

| Need | Names |
|---|---|
| Configuration | `load_config`, `Frozen`, `DatasetSection`, `StreamSection`, `OutputsSection`, `Column`, `Dtype`, `Role`; DARE's own workflow: `load_workflow`, `Workflow`, `PreprocessingSection`, `MissingRule`, `MissingAction`, `RangeRule`, `OrderingRule`, `LoggingSection`, `LogLevel`, `LogFormat` |
| Readers | `Reader`, `SingleFileReader`, `PartitionedReader`, `NoOptions`, `MemoryMapOptions`, `register_reader`, `build_reader`, `require_columns`, `common_length`, `natural_key` |
| Data | `Batch`, `Partition`, `FLAT_PARTITION` |
| Tasks | `produce`, `Consumer`, `run_workflow`, `Manifest`, `read_manifest`, `target_dir` |
| Errors | `DareError`, `ConfigError`, `ContractError`, `ReaderError`, `StreamError`, `TargetError`, `ProvenanceError`, `Location` |

Importing `dare` loads no format library and no workflow engine: `produce`, `Consumer` and `run_workflow` live in
modules that do, and are imported on their first use.

## A project's configuration

A project's root is a `Frozen` model (Pydantic, frozen, unknown keys refused) that holds DARE's sections beside its own:
a `DatasetSection` names the reader, its source, its options and the column contract; a `StreamSection` sets the batch
size and the prefetch depth; an `OutputsSection` sets the outputs root. `load_config(Root, config, overlays, sets)`
loads it as DARE loads its workflow: a base file, each overlay merged over it in order (mappings recursively, lists and
scalars replaced), then each `--set dotted.key=value`. Every failure is a `ConfigError` rendered `<source>:
<dotted.path>: <message>`, its source the file or `--set` that supplied the value. For every top-level field holding a
`DatasetSection`, the reader is looked up, its options are validated and the contract is checked at that field's path,
so a bad reader name, option or contract fails at load, before any task:

```
threshold.yaml: stations.threshold: Input should be greater than or equal to 0
options.yaml: dataset.options.memory_map: Extra inputs are not permitted
duplicate.yaml: dataset.columns.3.name: duplicate column name 'time_s'
```

A root built in code skips the loader; `produce` and `run_workflow` build the reader the same way before any target
exists.

## The reader

A reader subclasses `Reader` and registers under its `name` with `@register_reader`;
[`adding-a-format.md`](adding-a-format.md) walks through one, and `SingleFileReader` supplies `_find` for a one-file
source. A source of several partitions, entities of variable length each known by a label, derives from
`PartitionedReader` and implements `_find` (the files), `_partitions` (the labels, from metadata only) and
`_iter_partition(label)` (one partition's stored units); [`partitions.md`](partitions.md) holds the details. A reader
that widens a column's stored integer dtype to the contract's, an int32 stored for an int64 column, declares it by
overriding `widened()`: `build_reader` refuses a declaration that names no int column of the contract, and the manifest
records the declared columns as `widened`. A widening is declared, never silent.

## The consumer

A project's task writes its payload through a consumer, any object with the two methods of `Consumer`:

- `consume(directory, batch)`, once per validated batch, in stream order: a batch holds the rows of one partition
  (`batch.partition`), the partitions arrive in `partitions()` order, and a partition without rows arrives as no batch,
  while the manifest's `partitions` lists every partition;
- `finish(directory)`, once after the last batch and before publication, returns the rows the payload holds, which the
  manifest records as `rows_out`.

`directory` is the target's staging directory, its temporary sibling, renamed to the target at publication: a payload
refers to its own files relative to it. `manifest.json` there is DARE's; a consumer that writes it fails the build with
a `TargetError`. Every file the consumer opens there is closed before `finish` returns, best within the call that opened
it: the consumer is told of no failure, and Windows neither renames nor deletes a directory holding an open file. A file
held open across calls when the stream fails therefore keeps the staging directory on Windows, until a later build of
that target removes it; a consumer that closes each file within the call that opened it, as the sample's does, leaves
nothing on any platform.

## `produce`

`produce(task=..., root=..., dataset=..., stream=..., sections=..., consumer=..., upstream=None)` runs a project's task
and returns its manifest:

1. A `task` that is not one plain name (empty, `.`, `..`, or holding `/`, `\` or `:`) and a section named `dataset` or
   `stream`, the manifest's own, are each a `ValueError`.
2. The reader `dataset` names is built (`build_reader`): its lookup, its options and the contract are checked.
3. The key ([Keys](#keys)) names the target `<root>/<task>/<key>` (`target_dir`). An existing target returns its
   manifest, and the consumer is not called.
4. Otherwise the reader's batches, re-cut to `stream.batch_rows` rows (the last of each partition shorter) and
   prefetched `stream.prefetch_batches` deep, drive the consumer; then the manifest is written (the task, the key, the
   `dataset`, `stream` and project sections with their hashes, the inputs, row counts and timings, the partitions and
   the declared widenings) and the directory is published in one step. An exception at any point publishes nothing and
   removes the staging directory. So does a streamed partition that the listing taken before the stream lacks, or one
   arriving after a partition listed later: a `TargetError`, raised before the consumer sees that batch.

Without `upstream`, the key hashes the fingerprint of every file the reader resolves (absolute path, size and
modification time), and an input changed during the stream fails the build with a located `ReaderError` naming the
file. With `upstream`, the target of an earlier task, the key hashes that target's key instead, which the manifest
records as `upstream_key`, and every file the reader resolves must lie inside the upstream target, both paths resolved,
or the call is a `ValueError`: only then does the upstream key cover what is read. A relative or linked outputs root
passes; a file reached through a link that leaves the upstream target is refused. No preprocessing rule runs on this
path.

## `run_workflow`

`run_workflow(workflow, force=False, logger=None)` runs DARE's own tasks, Reading and Preprocessing, as a Luigi DAG over
a validated `Workflow`, loaded from files (`load_workflow`) or built in code, and returns 0 when every task succeeded
and no target is invalid, else 1. It builds the dataset's reader first, so an unknown reader, a bad option or a bad
contract fails as a `ConfigError` before any task exists. `force` removes the targets of the whole DAG first. One
summary line per task goes to `logger`, the `dare.tasks` logger by default. `pipeline.py` is its command line.

It applies no logging configuration: the workflow's `logging` section takes effect through the command line only, whose
`cli.start` applies it. `run_workflow` keeps Luigi from configuring logging too (`no_configure_logging`) and leaves
handlers and levels, those of Luigi's loggers included, to its caller.

## Keys

| Task | The key hashes |
|---|---|
| Reading | the `dataset` and `reading` sections and the input fingerprint |
| Preprocessing | Reading's key and the `preprocessing` section |
| A project's task | the `dataset` and `stream` sections, the input fingerprint and each project section by name |
| A project's task over an upstream | the `dataset` and `stream` sections, the upstream key and each project section by name |

A section is hashed through the sha256 of its canonical JSON, defaults included. A changed contract, reader option,
batch size or project setting therefore gives a new key, as does a changed input (path, size or modification time) of a
task without upstream, and no stale target is reused. A second task's key changes with its upstream's key, and so does
its `dataset.source`, which names the upstream target: rebuilding the first task under a new key rebuilds the second.

**Key stability.** A field added later to a hashed section enters its section's hash only when its value differs from
its default, so every section written before keeps its hash and every target its key; never through a blanket
`exclude_defaults`, which would also drop the default-valued fields today's hashes include and change every key.

## Manifests across versions

A manifest records two fields earlier versions of DARE did not write: `partitions`, the labels in stream order, and
`widened`, the declared widenings. DARE reads an earlier manifest as one flat partition (`[""]`) without widenings. The
compatibility is one way: an earlier DARE refuses a manifest holding the two fields ("not a manifest") while it finds
the target complete under the same key, so two versions keep separate outputs roots or rebuild with `--force`.

## The sample project

`dev/tests/stations.py` is a complete project: one compressed NumPy archive per station, each station a partition, its
`count` stored as int32 and widened to the contract's int64; a section of its own; a consumer that writes each station
back as an archive; and its two runner calls, from files through `load_config` and in code. The same reader reads its
payload back, so a second task can run over the first's target. `dev/tests/test_project.py` runs it and checks that
this text equals the file.

```python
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
```
