"""A task's named inputs: resources, each a dataset section read in one access mode, the one driving the task streamed
with its rules or pulled; their checks and builders; and `Resources`, which serves a project's consumer every resource
but the stream by name."""

from collections.abc import Mapping
from enum import StrEnum
from typing import Any, NamedTuple

from dare.constants import RESOURCE_NAME_REFUSED_CHARACTERS, SECTION_STREAM
from dare.contract import Batch, Partition, concatenate, empty_batch
from dare.errors import ConfigError, Location, ReaderError
from dare.readers.base import Reader, Scalar
from dare.readers.registry import build_reader
from dare.rules import RuleSet, build_rules
from dare.schema import DatasetSection


class AccessMode(StrEnum):
    """How a task reads a resource: streamed batch by batch, each partition looked up whole, one table read whole, the
    source's attributes, or pulled: each partition read whole on demand, in the consumer's own order. One resource
    drives a task, streamed or pulled (`DRIVERS`)."""

    STREAM = "stream"
    TABLE = "table"
    LOOKUP = "lookup"
    ATTRS = "attrs"
    RANDOM = "random"


DRIVERS = frozenset({AccessMode.STREAM, AccessMode.RANDOM})  # the modes of a resource that drives its task


class Resource(DatasetSection):
    """A dataset section read in the access mode `access`. The streamed resource may carry `rules`, each
    `{family: <registered name>, ...parameters}`, hashed as given and validated by its family when built."""

    access: AccessMode
    rules: tuple[dict[str, Any], ...] = ()


type Bundle = Mapping[str, Resource]


class BuiltInputs(NamedTuple):
    """A bundle's readers by name, and the streamed resource's rules, if it has any."""

    readers: dict[str, Reader]
    rules: RuleSet | None


def check_bundle(inputs: Bundle, path: str) -> str:
    """The name of the bundle's one driving resource, streamed or pulled. An empty bundle and one with no `stream` or
    `random` resource are a `ConfigError` at `path`; a second `stream` resource, in sorted name order, at its `access`,
    and then a second driver, a `random` resource beside a `stream` one or a second `random`, at its `access` too; a
    name holding `.` (names are dotted-path segments) or named `stream` (the manifest's own section) at
    `<path>.<name>`; an empty name at `<path>.`, the path through which a configuration's error names that entry's own
    source."""
    if not inputs:
        raise ConfigError(path, "a task reads at least one resource")
    names = sorted(inputs)
    for name in names:
        if not name:
            raise ConfigError(f"{path}.", "a resource name cannot be empty")
        refused = [character for character in RESOURCE_NAME_REFUSED_CHARACTERS if character in name]
        if refused:
            raise ConfigError(
                f"{path}.{name}", f"resource name {name!r} holds {refused[0]!r}: a name is one path segment"
            )
        if name == SECTION_STREAM:
            raise ConfigError(f"{path}.{name}", f"resource name {name!r} is the manifest's own section")
    streams = [name for name in names if inputs[name].access is AccessMode.STREAM]
    if len(streams) > 1:
        raise ConfigError(f"{path}.{streams[1]}.access", f"a task streams one resource: {streams[0]!r} already does")
    drivers = [name for name in names if inputs[name].access in DRIVERS]
    if not drivers:
        raise ConfigError(
            path, f"a task is driven by one resource: none has access {AccessMode.STREAM} or {AccessMode.RANDOM}"
        )
    if len(drivers) > 1:
        raise ConfigError(
            f"{path}.{drivers[1]}.access", f"a task is driven by one resource: {drivers[0]!r} already does"
        )
    return drivers[0]


def build_resources(inputs: Bundle, batch_rows: int, path: str) -> BuiltInputs:
    """Every resource of the bundle built at `<path>.<name>` (`build_resource`), in sorted name order."""
    readers: dict[str, Reader] = {}
    rules: RuleSet | None = None
    for name in sorted(inputs):
        readers[name], built = build_resource(inputs[name], batch_rows, f"{path}.{name}")
        rules = built if built is not None else rules
    return BuiltInputs(readers, rules)


def build_resource(resource: Resource, batch_rows: int, path: str) -> tuple[Reader, RuleSet | None]:
    """The resource's reader, built at `path` (`build_reader`), and its rule set when it has rules, built at
    `<path>.rules` (`build_rules`); rules on a resource that is not streamed are a `ConfigError` there."""
    if resource.rules and resource.access is not AccessMode.STREAM:
        raise ConfigError(f"{path}.rules", "rules bind to the streamed resource")
    reader = build_reader(resource, batch_rows, path)
    if not resource.rules:
        return reader, None
    return reader, build_rules(resource.rules, resource.columns, f"{path}.rules", source=resource.source)


class Resources:
    """The resources of one task run, served to its consumer by name, on the consumer's thread only (a reader in a
    session serves one read at a time); nothing is served for the streamed resource, whose reader is busy in the
    stream, while a pulled one is served as a lookup is. A name the bundle lacks, or a resource of another access mode,
    is a `ValueError`."""

    def __init__(self, inputs: Bundle, readers: Mapping[str, Reader]) -> None:
        self._inputs = inputs
        self._readers = readers
        self._tables: dict[str, Batch] = {}
        self._attrs: dict[str, Mapping[str, Scalar]] = {}

    def partitions(self, name: str) -> tuple[Partition, ...]:
        """The labels of the `lookup` or `random` resource `name`, in natural order (`Reader.partitions`)."""
        return self._served(name, AccessMode.LOOKUP, AccessMode.RANDOM).partitions()

    def lookup(self, name: str, label: Partition) -> Batch:
        """The partition `label` of the `lookup` or `random` resource `name`, whole, as one validated batch stamped
        `label`; a label the source does not list is a `ReaderError`."""
        return _whole(self._served(name, AccessMode.LOOKUP, AccessMode.RANDOM), label)

    def table(self, name: str) -> Batch:
        """The `table` resource `name` as one validated batch, read on first use and kept for the run; a source of
        several partitions is a `ReaderError`, a partitioned source being read by lookup."""
        reader = self._served(name, AccessMode.TABLE)
        if name not in self._tables:
            labels = reader.partitions()
            if len(labels) > 1:
                raise ReaderError(
                    Location(reader.source, 0, 0),
                    "a table resource holds one partition; read a partitioned source by lookup",
                )
            self._tables[name] = _whole(reader, labels[0])
        return self._tables[name]

    def attrs(self, name: str) -> Mapping[str, Scalar]:
        """The attributes of the `attrs` resource `name` (`Reader.attrs`), read on first use and kept for the run."""
        reader = self._served(name, AccessMode.ATTRS)
        if name not in self._attrs:
            self._attrs[name] = reader.attrs()
        return self._attrs[name]

    def _served(self, name: str, mode: AccessMode, *also: AccessMode) -> Reader:
        """The reader of the resource `name`, read by `mode` or one of `also`; the refusal names `mode`."""
        resource = self._inputs.get(name)
        if resource is None:
            raise ValueError(f"no resource {name!r}; the task's resources: {', '.join(sorted(self._inputs))}")
        if resource.access is not mode and resource.access not in also:
            raise ValueError(f"resource {name!r} is read by {resource.access}, not by {mode}")
        return self._readers[name]


def _whole(reader: Reader, label: Partition) -> Batch:
    """The partition `label` of `reader` as one validated batch: its units concatenated, or a batch of no rows of the
    contract's dtypes for a partition without units."""
    units = list(reader.read_partition(label))
    return concatenate(units) if units else empty_batch(reader.columns, label)
