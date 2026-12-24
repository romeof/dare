"""A sample project on dare's `run_task`: its reader, its rule family, its configuration, its consumer and its runner.

Each source is one NumPy archive whose members are `<label>.<column>`, each label a partition (`.<column>` for the
flat one), beside an optional `attributes` member holding the source's attributes as JSON. The task streams the
readings of every basin, cleaned by the project's own `flatline` rule and dare's keyless ordering rule, looks up each
basin's gauge offsets while it streams, reads the catalogue as one table and the station's attributes, and writes one
archive per basin and a summary. Text is stored as `<U` and read as NumPy's variable-width strings; days are stored as
`datetime64[D]` and travel as int64 days. The project imports dare only through its public API.
"""

import json
import zipfile
from collections.abc import Generator, Mapping, Sequence
from contextlib import AbstractContextManager
from pathlib import Path
from typing import Any

import numpy as np
from numpy.typing import NDArray
from pydantic import Field

from dare import (
    Batch,
    Column,
    ColumnRule,
    ConfigError,
    Frozen,
    Manifest,
    Mask,
    OutputsSection,
    Partition,
    PartitionedReader,
    Resource,
    Resources,
    RuleFamily,
    Scalar,
    SingleFileReader,
    StreamSection,
    Tally,
    load_config,
    register_reader,
    register_rule_family,
    require_columns,
    run_task,
)

TASK = "basins"
SECTION = "basins"
READINGS, GAUGES, CATALOGUE, STATION = "readings", "gauges", "catalogue", "station"
ATTRIBUTES = "attributes"  # the archive member holding the source's attributes as JSON
SEPARATOR = "."  # between a member's label and its column
SUFFIX = ".npz"
SUMMARY = "summary.json"
STRING = np.dtypes.StringDType()


@register_reader
class BasinsReader(PartitionedReader, SingleFileReader):
    """One archive per source, its members `<label>.<column>`: the labels are listed from the member names, and the
    listing, every partition and the attributes are read through one held archive, so a session opens it once."""

    name = "basins"
    # EOFError: an empty file; KeyError: a member the archive lacks
    LIBRARY_ERRORS = (OSError, EOFError, KeyError, ValueError, zipfile.BadZipFile)

    def _partitions(self) -> tuple[Partition, ...]:
        with self._archive() as archive:
            return tuple(dict.fromkeys(label for label, separator, _ in map(_split, archive.files) if separator))

    def _iter_partition(self, label: Partition) -> Generator[dict[str, NDArray[Any]], None, None]:
        with self._archive() as archive:
            present = (column for member, _, column in map(_split, archive.files) if member == label)
            require_columns(present, self.columns, self.location)
            arrays = {name: _converted(archive[f"{label}{SEPARATOR}{name}"]) for name in self.names}
        yield arrays

    def _attrs(self) -> Mapping[str, Scalar]:
        with self._archive() as archive:
            if ATTRIBUTES not in archive.files:
                return {}
            attributes: dict[str, Scalar] = json.loads(archive[ATTRIBUTES].item())
            return attributes

    def _archive(self) -> AbstractContextManager[Any]:
        path = self._file()
        return self.hold(path, lambda: np.load(path))


def _split(member: str) -> tuple[str, str, str]:
    return member.rpartition(SEPARATOR)


def _converted(array: NDArray[Any]) -> NDArray[Any]:
    """A stored array in the contract's dtype: text as variable-width strings, days as int64 days."""
    if array.dtype.kind == "U":
        return array.astype(STRING)
    if array.dtype.kind == "M":
        return array.astype(np.int64)
    return array


class FlatlineRule(ColumnRule):
    """A row whose columns all hold one value: a stuck sensor."""


@register_rule_family
class FlatlineFamily(RuleFamily[FlatlineRule]):
    """Drops a row whose listed columns all hold one value, under `flatline.<columns>`."""

    name = "flatline"
    Parameters = FlatlineRule

    @classmethod
    def check(cls, rule: FlatlineRule, columns: Mapping[str, Column], path: str) -> None:
        if len(rule.names) < 2:
            raise ConfigError(path, "a flatline rule compares two or more columns")

    def apply(self, arrays: Mapping[str, NDArray[Any]], keep: Mask, tally: Tally) -> None:
        first, *others = (arrays[name] for name in self.rule.names)
        tally.drop(self.own_id, keep & np.logical_and.reduce([other == first for other in others]))


class BasinsSection(Frozen):
    """The project's own settings of its task, hashed into its key: the scale applied to the gauge offsets."""

    scale: float = Field(gt=0)


class BasinsWorkflow(Frozen):
    """The project's root: one task's resources, dare's stream and outputs sections, and the project's own."""

    inputs: dict[str, Resource] = Field(min_length=1)
    stream: StreamSection
    outputs: OutputsSection
    basins: BasinsSection


class BasinsConsumer:
    """Writes one archive per basin, its levels shifted by the basin's gauge offsets, looked up while the stream runs;
    then, in `finish`, a summary of the station's attributes, the catalogue's names, the rows of one basin's gauges read
    again, and the rows written."""

    def __init__(self, section: BasinsSection) -> None:
        self.rows = 0
        self._scale = section.scale
        self._held: list[Batch] = []
        self._resources: Resources | None = None

    def begin(self, directory: Path, resources: Resources) -> None:
        self._resources = resources

    def consume(self, directory: Path, batch: Batch) -> None:
        if self._held and self._held[0].partition != batch.partition:
            self._write(directory)
        self._held.append(batch)

    def finish(self, directory: Path) -> int:
        if self._held:
            self._write(directory)
        resources = self._served()
        first = resources.partitions(GAUGES)[0]
        summary = {
            "station": dict(resources.attrs(STATION)),
            "basins": resources.table(CATALOGUE)["name"].tolist(),
            "gauges": {first: resources.lookup(GAUGES, first).rows},
            "rows": self.rows,
        }
        (directory / SUMMARY).write_text(json.dumps(summary, sort_keys=True), encoding="utf-8")
        return self.rows

    def _write(self, directory: Path) -> None:
        label = self._held[0].partition
        arrays = {name: np.concatenate([batch[name] for batch in self._held]) for name in self._held[0]}
        gauges = self._served().lookup(GAUGES, label)
        offsets = dict(zip(gauges["gauge"].tolist(), gauges["offset"].tolist(), strict=True))
        offset = np.array([offsets[gauge] for gauge in arrays["gauge"].tolist()], dtype=np.float32) * self._scale
        np.savez_compressed(
            directory / f"{label}{SUFFIX}",
            allow_pickle=False,
            day=arrays["day"].astype("datetime64[D]"),
            low=arrays["low"] + offset,
            high=arrays["high"] + offset,
            quality=np.array(arrays["quality"].tolist(), dtype=np.str_),  # NumPy casts its strings to sized text only
        )
        self.rows += len(arrays["day"])
        self._held = []

    def _served(self) -> Resources:
        if self._resources is None:
            raise ValueError("the consumer runs through run_task, which calls begin before the first batch")
        return self._resources


def run_basins(root: BasinsWorkflow, consumer: BasinsConsumer, *, upstream: Path | None = None) -> Manifest:
    """The project's task over the resources `root` configures, or over the target of an earlier task (`upstream`)."""
    return run_task(
        task=TASK,
        root=Path(root.outputs.root),
        inputs=root.inputs,
        stream=root.stream,
        sections={SECTION: root.basins},
        consumer=consumer,
        upstream=upstream,
    )


def run_from_files(config: Path, overlays: Sequence[Path], sets: Sequence[str]) -> Manifest:
    """The project's task over the root loaded from a base file, overlays and `--set` items."""
    root = load_config(BasinsWorkflow, config, overlays, sets)
    return run_basins(root, BasinsConsumer(root.basins))


def write_archive(path: Path, partitions: Mapping[Partition, Mapping[str, NDArray[Any]]], **attributes: Scalar) -> Path:
    """A source archive at `path`: each partition's columns as members `<label>.<column>`, the attributes as JSON."""
    path.parent.mkdir(parents=True, exist_ok=True)
    members = {
        f"{label}{SEPARATOR}{name}": array for label, arrays in partitions.items() for name, array in arrays.items()
    }
    if attributes:
        members[ATTRIBUTES] = np.array(json.dumps(attributes))
    np.savez(path, allow_pickle=False, **members)
    return path
