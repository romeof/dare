"""A task's named inputs: resources, each a dataset section read in one access mode, the one driving the task streamed
with its rules or pulled; their checks, the sources stated relative to an upstream target bound to it, and their
builders; and `Resources`, which serves a project's consumer every resource but the stream by name."""

from collections.abc import Iterable, Mapping
from enum import StrEnum
from pathlib import Path, PurePath
from typing import Any, NamedTuple, Self

from pydantic import Field, ValidationError, model_validator

from dare.constants import FLAT_PARTITION, RESOURCE_NAME_REFUSED_CHARACTERS, SECTION_STREAM
from dare.contract import Batch, Partition, concatenate, empty_batch
from dare.errors import ConfigError, Location, ReaderError
from dare.readers.base import Reader, Scalar
from dare.readers.registry import build_reader
from dare.rules import RuleSet, build_rules
from dare.schema import Column, DatasetSection, added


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


def _is_empty(columns: object) -> bool:
    """Whether `columns` is the empty contract, which a dump leaves out. A field carrying this test keeps `Resource`'s
    own declaration."""
    return columns == ()


class Resource(DatasetSection):
    """A dataset section read in the access mode `access`. The streamed resource may carry `rules`, each
    `{family: <registered name>, ...parameters}`, hashed as given and validated by its family when built.

    An `attrs` resource may omit `columns`, since its reader reads no column: its contract is then empty and left out of
    its dump, which validates again. In every other mode the omission is refused as a missing field on validation, which
    no type checker foresees. A resource stating its columns dumps and hashes as before, and a subclass that declares
    `columns` itself, with a default, say, or under an alias, keeps what it declares. In a union with a type that fits
    an omission alike, Pydantic takes the first listed.

    With `relative_to_upstream`, `source` is a path relative to the resource's upstream target, `.` the target itself: a
    run binds it (`bind_sources`), and the reader gets it absolute and normalized, without a trailing slash or a `.`
    segment, the separators the platform's, the links in the target's own path followed. The key hashes it as written,
    so `a` and `a/` give two keys, and a moved outputs root changes neither. While false, the field is left out of the
    dump, so a resource that never states it hashes as before."""

    # The default is never validated, even under a subclass whose configuration validates defaults: `min_length`
    # refuses it, as it does a stated empty contract.
    columns: tuple[Column, ...] = Field(default=(), min_length=1, validate_default=False, exclude_if=_is_empty)
    access: AccessMode
    rules: tuple[dict[str, Any], ...] = ()
    relative_to_upstream: bool = added(False)

    # After the fields, never before them: for a validator of the input Pydantic turns JSON into Python objects first,
    # in which a strict field refuses the lists and strings JSON is made of.
    @model_validator(mode="after")
    def _requires_columns(self) -> Self:
        """The omission refused in every mode but `attrs`, as Pydantic refuses a missing field and at the same key. A
        contract a subclass's validator emptied was stated, and a field a subclass declares answers for itself."""
        if self.columns or "columns" in self.model_fields_set or self.access == AccessMode.ATTRS:
            return self
        field = type(self).model_fields.get("columns")  # None where a subclass makes it a class variable
        if field is None or field.exclude_if is not _is_empty:
            return self
        key = field.validation_alias if isinstance(field.validation_alias, str) else "columns"
        stated = {name: value for name, value in vars(self).items() if name in self.model_fields_set}
        raise ValidationError.from_exception_data(
            type(self).__name__, [{"type": "missing", "loc": (key,), "input": stated}]
        )

    @property
    def unbound(self) -> bool:
        """Whether `source` is relative to an upstream target no run has bound it to yet."""
        return self.relative_to_upstream


type Bundle = Mapping[str, Resource]


class BuiltInputs(NamedTuple):
    """A bundle's readers by name, and the streamed resource's rules, if it has any."""

    readers: dict[str, Reader]
    rules: RuleSet | None


def check_bundle(inputs: Bundle, path: str) -> str:
    """The name of the bundle's one driving resource, streamed or pulled. An empty bundle and one with no `stream` or
    `random` resource are a `ConfigError` at `path`; a second `stream` resource, in sorted name order, at its `access`,
    and then a second driver, a `random` resource beside a `stream` one or a second `random`, at its `access` too; a
    name that is no `str` (a key of a mapping typed `dict[int, Resource]`), holds `.` (names are dotted-path segments)
    or is `stream` (the manifest's own section) at `<path>.<name>`; an empty name at `<path>.`, the path through which
    a configuration's error names that entry's own source."""
    if not inputs:
        raise ConfigError(path, "a task reads at least one resource")
    for name in inputs:  # before the sort: names of mixed types do not sort
        if not isinstance(name, str):
            raise ConfigError(f"{path}.{name}", f"resource name {name!r} is not a str: a name is one path segment")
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


def bind_sources(inputs: Bundle, targets: Mapping[str, Path], path: str) -> dict[str, Resource]:
    """The bundle with every resource bound (`bind_source`) to its upstream target, given in `targets` by its name."""
    return {name: bind_source(inputs[name], targets.get(name), f"{path}.{name}") for name in sorted(inputs)}


def bind_source(resource: Resource, target: Path | None, path: str) -> Resource:
    """`resource` as its reader is built: itself, or, relative to its upstream target, a copy whose `source` is the
    absolute path inside `target`, so no read depends on the working directory. Without a target it is a `ConfigError`
    at `<path>.relative_to_upstream`; a `source` with a root, a drive or a `..` is one at `<path>.source`, judged as
    text, so the loader, which has no target yet, refuses what a run refuses."""
    if not resource.relative_to_upstream:
        return resource
    if target is None:
        raise ConfigError(f"{path}.relative_to_upstream", "no upstream target is named for this resource")
    relative = PurePath(resource.source)
    if relative.anchor or ".." in relative.parts:
        raise ConfigError(
            f"{path}.source", f"expected a path relative to the upstream target, without '..', got {resource.source!r}"
        )
    return resource.model_copy(update={"source": str(target.resolve() / relative), "relative_to_upstream": False})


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
    is a `ValueError`. `section` alone answers in every mode: a worker thread or process builds its own reader from the
    section it returns."""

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
        reader = self._served(name, AccessMode.LOOKUP, AccessMode.RANDOM)
        return _whole(reader.read_partition(label), reader.columns, label)

    def table(self, name: str) -> Batch:
        """The `table` resource `name` as one validated batch, read on first use and kept for the run: its one
        partition, or no rows where the source lists none. A source of several partitions is a `ReaderError`, a
        partitioned source being read by lookup."""
        reader = self._served(name, AccessMode.TABLE)
        if name not in self._tables:
            labels = reader.partitions()
            if len(labels) > 1:
                raise ReaderError(
                    Location(reader.source, 0, 0),
                    "a table resource holds one partition; read a partitioned source by lookup",
                )
            label = labels[0] if labels else FLAT_PARTITION
            batches = reader.read_partition(label) if labels else reader.batches()  # none, after the reader's checks
            self._tables[name] = _whole(batches, reader.columns, label)
        return self._tables[name]

    def attrs(self, name: str) -> Mapping[str, Scalar]:
        """The attributes of the `attrs` resource `name` (`Reader.attrs`), read on first use and kept for the run."""
        reader = self._served(name, AccessMode.ATTRS)
        if name not in self._attrs:
            self._attrs[name] = reader.attrs()
        return self._attrs[name]

    def _served(self, name: str, mode: AccessMode, *also: AccessMode) -> Reader:
        """The reader of the resource `name`, read by `mode` or one of `also`; the refusal names `mode`."""
        resource = self.section(name)
        if resource.access is not mode and resource.access not in also:
            raise ValueError(f"resource {name!r} is read by {resource.access}, not by {mode}")
        return self._readers[name]

    def section(self, name: str) -> Resource:
        """The section the task reads the resource `name` from, of any access mode: the configured one, or, where its
        `source` is relative to its upstream target, a copy with that `source` bound to it, so a reader built from it in
        any process reads the task's files (`build_reader`). Only `source` and `relative_to_upstream`, then false,
        differ: the options, a subclass's own fields and a value it keeps beside them, a cached property, say, are the
        configured section's."""
        resource = self._inputs.get(name)
        if resource is None:
            raise ValueError(f"no resource {name!r}; the task's resources: {', '.join(sorted(self._inputs))}")
        return resource


def _whole(batches: Iterable[Batch], columns: tuple[Column, ...], label: Partition) -> Batch:
    """`batches`, those of the partition `label`, as one validated batch: concatenated, or a batch of no rows of the
    contract's dtypes when there is none."""
    units = list(batches)
    return concatenate(units) if units else empty_batch(columns, label)
