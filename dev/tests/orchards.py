"""A sample project on dare's task graph: three tasks, a reader, the consumers, the graph and the command line.

Each source holds one NumPy archive per orchard, each orchard a partition labelled by the file stem. `harvest` streams
the day's weighings of every tree, cleaned by the source's rules, and writes one archive per orchard when dare ends
that orchard's partition; `yields` pulls the expected yields of every orchard, in reverse listing order, and a worker
process reads one orchard again through a reader of its own; `summary` streams the harvest's target and looks up the
yields' target, both its upstreams, and writes each orchard's totals. The project imports dare only through its public
API.
"""

import argparse
import functools
import json
import logging
import multiprocessing
import zipfile
from collections.abc import Generator, Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

import numpy as np
from numpy.typing import NDArray
from pydantic import Field

from dare import (
    AccessMode,
    Batch,
    Column,
    Consumer,
    Dtype,
    Frozen,
    LoggingSection,
    Manifest,
    OutputsSection,
    Partition,
    PartitionedReader,
    Resource,
    ResourceConsumer,
    Resources,
    Role,
    StreamSection,
    Task,
    build_reader,
    cli,
    logconfig,
    register_reader,
    require_columns,
    run_graph,
    run_task,
)

HARVEST, YIELDS, SUMMARY = "harvest", "yields", "summary"  # the tasks; each resource is named after its task
WEIGHTS = "weights"  # the harvest task's own section
READER = "orchards"
SUFFIX = ".npz"
WORKER = "worker"  # the folder of the yields target in which its worker process writes
SUMMARY_FILE = "summary.json"
WORKER_TIMEOUT_S = 60
BRIEF = "brief"  # a log format of the project's own, registered at import, before a configuration names it
HARVEST_COLUMNS = (
    Column(name="day", dtype=Dtype.INT64, role=Role.TIME, unit="D"),
    Column(name="tree", dtype=Dtype.INT64, role=Role.KEY),
    Column(name="kilos", dtype=Dtype.FLOAT32, role=Role.VALUE, unit="kg"),
)
YIELD_COLUMNS = (
    Column(name="tree", dtype=Dtype.INT64, role=Role.KEY),
    Column(name="expected", dtype=Dtype.FLOAT32, role=Role.VALUE, unit="kg"),
)

logconfig.register_format(BRIEF, functools.partial(logging.Formatter, "%(levelname)s %(name)s: %(message)s"))


@register_reader
class OrchardsReader(PartitionedReader):
    """One archive per orchard in the source directory, labelled by its file stem; one unit per archive, opened
    through `self.hold`, so a session shares it."""

    name = READER
    # EOFError: an empty file; KeyError: a member the archive lacks
    LIBRARY_ERRORS = (OSError, EOFError, KeyError, ValueError, zipfile.BadZipFile)

    def _find(self) -> Iterable[Path]:
        directory = Path(self.source)
        found = directory.glob(f"*{SUFFIX}", case_sensitive=True) if directory.is_dir() else ()
        return (path for path in found if path.is_file())

    def _partitions(self) -> tuple[Partition, ...]:
        return tuple(path.stem for path in self.resolve())

    def _iter_partition(self, label: Partition) -> Generator[dict[str, NDArray[Any]], None, None]:
        path = Path(self.source) / f"{label}{SUFFIX}"
        self._begin_file(path)
        with self.hold(path, lambda: np.load(path)) as archive:
            require_columns(archive.files, self.columns, self.location)
            arrays = {name: archive[name] for name in self.names}
        yield arrays


class WeightsSection(Frozen):
    """The project's own setting of its harvest task, hashed into that task's key: the factor its weights are scaled
    by."""

    scale: float = Field(gt=0)


class OrchardsWorkflow(Frozen):
    """The project's root: the harvest and yields sources, each the one resource of its task, dare's stream and
    outputs sections, the project's own section and the logging `cli.start` applies."""

    harvest: Resource
    yields: Resource
    stream: StreamSection
    outputs: OutputsSection
    weights: WeightsSection
    logging: LoggingSection = Field(default_factory=LoggingSection)


class HarvestConsumer:
    """Writes one archive per orchard, its weights scaled: an orchard's batches are held until dare ends its partition,
    so an orchard without rows, or one the rules emptied, is written without rows; a failure drops what is held."""

    def __init__(self, section: WeightsSection) -> None:
        self.rows = 0
        self._scale = section.scale
        self._held: list[Batch] = []

    def consume(self, directory: Path, batch: Batch) -> None:
        self._held.append(batch)

    def end_partition(self, directory: Path, label: Partition) -> None:
        arrays = {column.name: joined(self._held, column) for column in HARVEST_COLUMNS}
        arrays["kilos"] = arrays["kilos"] * self._scale
        save(directory / f"{label}{SUFFIX}", arrays)
        self.rows += len(arrays["day"])
        self._held = []

    def finish(self, directory: Path) -> int:
        return self.rows

    def abort(self, directory: Path, error: BaseException) -> None:
        self._held = []


class YieldsConsumer:
    """Pulls every orchard of the yields resource whole, in reverse listing order (or in listing order), each written
    as an archive; a worker process then reads the first orchard through a reader it builds from the resource's
    section and writes its copy under `worker/`, as a project's workers read their share. Records the labels it
    pulled, in order."""

    def __init__(self, section: Resource, batch_rows: int, *, reverse: bool = True) -> None:
        self.pulled: list[Partition] = []
        self._section = section
        self._batch_rows = batch_rows
        self._reverse = reverse
        self._resources: Resources | None = None

    def begin(self, directory: Path, resources: Resources) -> None:
        self._resources = resources

    def consume(self, directory: Path, batch: Batch) -> None:
        raise ValueError("a pulled task is streamed no batch")

    def finish(self, directory: Path) -> int:
        resources = served(self._resources)
        labels = resources.partitions(YIELDS)
        rows = 0
        for label in reversed(labels) if self._reverse else labels:
            batch = resources.lookup(YIELDS, label)
            save(directory / f"{label}{SUFFIX}", batch)
            self.pulled.append(label)
            rows += batch.rows
        (directory / WORKER).mkdir()
        with multiprocessing.get_context("spawn").Pool(1) as pool:
            work = (self._section, self._batch_rows, labels[0], directory / WORKER)
            pool.apply_async(read_in_child, work).get(timeout=WORKER_TIMEOUT_S)
        return rows


class SummaryConsumer:
    """Sums each orchard's harvested weight from the stream of the harvest's target and, when dare ends the orchard's
    partition, looks up its expected yield in the yields' target; writes the totals in `finish`, one row per orchard."""

    def __init__(self) -> None:
        self.totals: dict[Partition, dict[str, float]] = {}
        self._harvested = 0.0
        self._resources: Resources | None = None

    def begin(self, directory: Path, resources: Resources) -> None:
        self._resources = resources

    def consume(self, directory: Path, batch: Batch) -> None:
        self._harvested += float(batch["kilos"].sum())

    def end_partition(self, directory: Path, label: Partition) -> None:
        expected = float(served(self._resources).lookup(YIELDS, label)["expected"].sum())
        self.totals[label] = {"harvested": self._harvested, "expected": expected}
        self._harvested = 0.0

    def finish(self, directory: Path) -> int:
        (directory / SUMMARY_FILE).write_text(json.dumps(self.totals, sort_keys=True), encoding="utf-8")
        return len(self.totals)


def main(argv: Sequence[str] | None = None) -> int:
    """The project's command line: its graph over the root its configuration gives; exit code 1, after each failure's
    own ERROR record, with one line naming the failed and the blocked tasks."""
    parser = argparse.ArgumentParser(description="Run the orchards project's tasks.")
    cli.add_arguments(parser)
    args = parser.parse_args(argv)
    with cli.exit_on_error():
        run_graph(graph(cli.start(args, OrchardsWorkflow)))
    return 0


def graph(
    root: OrchardsWorkflow,
    *,
    harvest: Consumer | None = None,
    yields: ResourceConsumer | None = None,
    summary: Consumer | None = None,
    rebuild: bool = False,
) -> list[Task]:
    """The project's three tasks over `root`, `summary` reading the targets of `harvest` and `yields`; each task runs
    the consumer given for it, else a fresh one of the sample's own, and with `rebuild` every task is built again."""

    def run_harvest_task(targets: Mapping[str, Path]) -> Manifest:
        return run_harvest(root, HarvestConsumer(root.weights) if harvest is None else harvest, rebuild=rebuild)

    def run_yields_task(targets: Mapping[str, Path]) -> Manifest:
        consumer = YieldsConsumer(root.yields, root.stream.batch_rows) if yields is None else yields
        return run_yields(root, consumer, rebuild=rebuild)

    def run_summary_task(targets: Mapping[str, Path]) -> Manifest:
        return run_summary(root, targets, SummaryConsumer() if summary is None else summary, rebuild=rebuild)

    return [
        Task(HARVEST, run_harvest_task),
        Task(YIELDS, run_yields_task),
        Task(SUMMARY, run_summary_task, reads=(HARVEST, YIELDS)),
    ]


def run_harvest(root: OrchardsWorkflow, consumer: Consumer, *, rebuild: bool = False) -> Manifest:
    """The harvest task: its source streamed, cleaned by its rules, to `consumer`."""
    return run_task(
        task=HARVEST,
        root=Path(root.outputs.root),
        inputs={HARVEST: root.harvest},
        stream=root.stream,
        sections={WEIGHTS: root.weights},
        consumer=consumer,
        rebuild=rebuild,
    )


def run_yields(root: OrchardsWorkflow, consumer: ResourceConsumer, *, rebuild: bool = False) -> Manifest:
    """The yields task: its source, a `random` resource, pulled by `consumer`."""
    return run_task(
        task=YIELDS,
        root=Path(root.outputs.root),
        inputs={YIELDS: root.yields},
        stream=root.stream,
        sections={},
        consumer=consumer,
        rebuild=rebuild,
    )


def run_summary(
    root: OrchardsWorkflow, targets: Mapping[str, Path], consumer: Consumer, *, rebuild: bool = False
) -> Manifest:
    """The summary task over the targets of the harvest and the yields, each the upstream its resource is read from."""
    return run_task(
        task=SUMMARY,
        root=Path(root.outputs.root),
        inputs=summary_inputs(targets),
        stream=root.stream,
        sections={},
        consumer=consumer,
        upstream={HARVEST: targets[HARVEST], YIELDS: targets[YIELDS]},
        rebuild=rebuild,
    )


def summary_inputs(targets: Mapping[str, Path]) -> dict[str, Resource]:
    """The summary task's resources, read from `targets`: the harvest's streamed to its consumer, the yields' looked
    up."""
    return {
        HARVEST: Resource(
            reader=READER, source=str(targets[HARVEST]), columns=HARVEST_COLUMNS, access=AccessMode.STREAM
        ),
        YIELDS: Resource(reader=READER, source=str(targets[YIELDS]), columns=YIELD_COLUMNS, access=AccessMode.LOOKUP),
    }


def read_in_child(section: Resource, batch_rows: int, label: Partition, directory: Path) -> None:
    """A worker process's share: the orchard `label` read by a reader this process builds from `section`, written as an
    archive in `directory`."""
    batches = list(build_reader(section, batch_rows).read_partition(label))
    save(directory / f"{label}{SUFFIX}", {column.name: joined(batches, column) for column in section.columns})


def write_orchards(directory: Path, orchards: Mapping[Partition, Mapping[str, NDArray[Any]]]) -> Path:
    """A synthetic source in `directory`: one archive per orchard, each column a member."""
    directory.mkdir(parents=True)
    for label, arrays in orchards.items():
        save(directory / f"{label}{SUFFIX}", arrays)
    return directory


def joined(batches: Sequence[Batch], column: Column) -> NDArray[Any]:
    """The column's rows across `batches`, in order; none, of its dtype, without a batch."""
    return np.concatenate([batch[column.name] for batch in batches]) if batches else np.empty(0, column.numpy_dtype)


def save(path: Path, arrays: Mapping[str, NDArray[Any]]) -> None:
    np.savez_compressed(path, allow_pickle=False, **arrays)


def served(resources: Resources | None) -> Resources:
    """The `Resources` object `begin` handed a consumer."""
    if resources is None:
        raise ValueError("the consumer runs through run_task, which calls begin first")
    return resources
