"""Typed configuration: the Pydantic models of the workflow and its sections, and the column dtype map.

Every model derives from `Frozen`: frozen, unknown keys refused, ±inf written as JSON constants, hashed and compared
through the sha256 of its canonical JSON (`content_hash`), so a section holding dicts and lists stays hashable and
equal sections always hash alike. Single-field constraints sit on the fields; every check spanning two or more fields
lives in the one `Workflow` validator, which raises `ConfigError` with the dotted path of the offending field; the
column contract's check (`check_columns`) also runs wherever a reader is built, so a project's own root gets it too.

The task keys hash the dataset, stream and preprocessing sections and their columns, defaults included. A field added
later to one of them enters `content_hash` only when its value differs from its default, so every section written
before keeps its hash and every target its key; never through a blanket `exclude_defaults`, which would drop the
default-valued fields today's hashes include and change every key.
"""

import hashlib
import json
import math
import reprlib
from enum import StrEnum
from typing import Any, Self

import numpy as np
from pydantic import BaseModel, ConfigDict, Field, StrictFloat, StrictInt, ValidationError, model_validator
from pydantic_core import ErrorDetails

from dare.errors import ConfigError


class Frozen(BaseModel):
    """Base of every configuration model: immutable, strict about keys, identified by its content."""

    model_config = ConfigDict(frozen=True, extra="forbid", ser_json_inf_nan="constants")

    @property
    def content_hash(self) -> str:
        """The sha256 hex digest of this model's canonical JSON."""
        return canonical_hash(self.model_dump(mode="json"))

    def __hash__(self) -> int:
        return hash(self.content_hash)

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Frozen) and type(other) is type(self) and other.content_hash == self.content_hash


class Dtype(StrEnum):
    INT64 = "int64"
    INT32 = "int32"
    FLOAT64 = "float64"
    FLOAT32 = "float32"
    BOOL = "bool"


class Role(StrEnum):
    TIME = "time"
    KEY = "key"
    VALUE = "value"


class MissingAction(StrEnum):
    DROP = "drop"
    FILL = "fill"
    KEEP = "keep"


class LogLevel(StrEnum):
    DEBUG = "DEBUG"
    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"
    CRITICAL = "CRITICAL"


class LogFormat(StrEnum):
    TEXT = "text"
    JSON = "json"


NUMPY_DTYPES: dict[Dtype, np.dtype[Any]] = {
    Dtype.INT64: np.dtype(np.int64),
    Dtype.INT32: np.dtype(np.int32),
    Dtype.FLOAT64: np.dtype(np.float64),
    Dtype.FLOAT32: np.dtype(np.float32),
    Dtype.BOOL: np.dtype(np.bool_),
}


class Column(Frozen):
    """One column of the data contract."""

    name: str
    dtype: Dtype
    role: Role
    nullable: bool = False
    unit: str | None = None

    @property
    def numpy_dtype(self) -> np.dtype[Any]:
        return NUMPY_DTYPES[self.dtype]

    def scalar(self, value: int | float) -> np.generic:
        """`value` as this column's NumPy scalar: exact for an in-range int; a float overflow becomes ±inf."""
        with np.errstate(over="ignore"):
            scalar: np.generic = self.numpy_dtype.type(value)
        return scalar


class DatasetSection(Frozen):
    """The input: a registered reader, its source string and options, and the column contract."""

    reader: str
    source: str
    options: dict[str, Any] = Field(default_factory=dict)
    columns: tuple[Column, ...] = Field(min_length=1)


class StreamSection(Frozen):
    """How a stage streams: rows per batch and batches prefetched by a producer thread (0 = same thread)."""

    batch_rows: StrictInt = Field(gt=0)
    prefetch_batches: StrictInt = Field(ge=0)


class MissingRule(Frozen):
    column: str
    action: MissingAction
    value: StrictInt | StrictFloat | None = None


class RangeRule(Frozen):
    column: str
    min: StrictInt | StrictFloat
    max: StrictInt | StrictFloat


class OrderingRule(Frozen):
    key: str
    time: str


class PreprocessingSection(StreamSection):
    """The cleaning rules, applied family by family in this field order."""

    missing: tuple[MissingRule, ...] = ()
    range: tuple[RangeRule, ...] = ()
    ordering: tuple[OrderingRule, ...] = ()


class OutputsSection(Frozen):
    root: str


class LoggingSection(Frozen):
    """Logging, an optional section: the root level, text or JSON records on stderr, and the level of Luigi's loggers
    (`docs/practices.md`, Logging)."""

    level: LogLevel = LogLevel.INFO
    format: LogFormat = LogFormat.TEXT
    luigi_level: LogLevel = LogLevel.WARNING


class Workflow(Frozen):
    """The whole validated configuration."""

    dataset: DatasetSection
    reading: StreamSection
    preprocessing: PreprocessingSection
    outputs: OutputsSection
    logging: LoggingSection = Field(default_factory=LoggingSection)

    @model_validator(mode="after")
    def _cross_field_checks(self) -> Self:
        columns = check_columns(self.dataset.columns, "dataset.columns")
        _check_missing(self.preprocessing.missing, columns)
        _check_range(self.preprocessing.range, columns)
        _check_ordering(self.preprocessing.ordering, columns)
        return self


def check_columns(columns: tuple[Column, ...], path: str) -> dict[str, Column]:
    """The contract's columns by name; a duplicate name, or a nullable column that is not float, is a `ConfigError` at
    its dotted path under `path`, the path of the contract itself."""
    by_name: dict[str, Column] = {}
    for index, column in enumerate(columns):
        at = f"{path}.{index}"
        if column.name in by_name:
            raise ConfigError(f"{at}.name", f"duplicate column name {column.name!r}")
        if column.nullable and column.numpy_dtype.kind != "f":
            raise ConfigError(f"{at}.nullable", "only float columns may be nullable: NaN marks a missing value")
        by_name[column.name] = column
    return by_name


def _check_missing(rules: tuple[MissingRule, ...], columns: dict[str, Column]) -> None:
    seen: set[str] = set()
    for index, rule in enumerate(rules):
        path = f"preprocessing.missing.{index}"
        column = _known(rule.column, f"{path}.column", columns)
        _once(rule.column, seen, f"{path}.column", "missing rule")
        if not column.nullable:
            raise ConfigError(f"{path}.column", f"missing rules need a nullable float column, not {column.name!r}")
        if rule.action is MissingAction.FILL:
            _check_fill(rule.value, column, f"{path}.value")
        elif rule.value is not None:
            raise ConfigError(f"{path}.value", f"only the fill action takes a value, not {rule.action}")


def _check_range(rules: tuple[RangeRule, ...], columns: dict[str, Column]) -> None:
    seen: set[str] = set()
    for index, rule in enumerate(rules):
        path = f"preprocessing.range.{index}"
        column = _known(rule.column, f"{path}.column", columns)
        _once(rule.column, seen, f"{path}.column", "range rule")
        if column.numpy_dtype.kind not in "if":
            raise ConfigError(f"{path}.column", f"range rules apply only to int and float columns, not {column.dtype}")
        for bound, value in (("min", rule.min), ("max", rule.max)):
            _check_bound(value, column, f"{path}.{bound}")
        if rule.min > rule.max:
            raise ConfigError(f"{path}.max", f"max {rule.max!r} is below min {rule.min!r}")


def _check_ordering(rules: tuple[OrderingRule, ...], columns: dict[str, Column]) -> None:
    seen: set[str] = set()
    for index, rule in enumerate(rules):
        path = f"preprocessing.ordering.{index}"
        key = _known(rule.key, f"{path}.key", columns)
        _once(rule.key, seen, f"{path}.key", "ordering rule")
        if key.role is not Role.KEY or key.numpy_dtype.kind != "i":
            raise ConfigError(f"{path}.key", f"column {rule.key!r} needs role key and an int dtype")
        time = _known(rule.time, f"{path}.time", columns)
        if time.role is not Role.TIME or time.dtype is not Dtype.INT64:
            raise ConfigError(f"{path}.time", f"column {rule.time!r} needs role time and dtype int64")


def _known(name: str, path: str, columns: dict[str, Column]) -> Column:
    if name not in columns:
        raise ConfigError(path, f"unknown column {name!r}")
    return columns[name]


def _once(name: str, seen: set[str], path: str, family: str) -> None:
    """One rule per column and family, so every rule id, and every report entry, is unique."""
    if name in seen:
        raise ConfigError(path, f"a second {family} for {name!r}")
    seen.add(name)


def _check_fill(value: int | float | None, column: Column, path: str) -> None:
    if value is None:
        raise ConfigError(path, "the fill action needs a value")
    if not np.isfinite(_cast(value, column, path)):
        raise ConfigError(path, f"fill value {value!r} is not finite as {column.dtype}")


def _check_bound(value: int | float, column: Column, path: str) -> None:
    """A bound is a number, never NaN; on a float column a finite bound stays finite in the column's dtype (`.inf` or
    `-.inf` leaves a side open); on an int column an exact in-range int, so the rule's cast is exact."""
    if isinstance(value, float) and math.isnan(value):
        raise ConfigError(path, "a bound cannot be NaN")
    if column.numpy_dtype.kind != "i":
        cast = _cast(value, column, path)
        if math.isfinite(value) and not np.isfinite(cast):
            raise ConfigError(path, f"bound {value!r} overflows {column.dtype}; use .inf for an open side")
        return
    if not isinstance(value, int):
        raise ConfigError(path, f"{column.dtype} column {column.name!r} needs int bounds: a float cannot hold them all")
    info = np.iinfo(column.numpy_dtype)
    if not info.min <= value <= info.max:
        raise ConfigError(path, f"bound {value} lies outside the {column.dtype} range")


def _cast(value: int | float, column: Column, path: str) -> np.generic:
    """`value` as the column's NumPy scalar; a number beyond float64's range is refused."""
    try:
        return column.scalar(value)
    except OverflowError as exc:
        raise ConfigError(path, f"{value!r} overflows {column.dtype}") from exc


def canonical_hash(value: object) -> str:
    """The sha256 hex digest of `value`'s canonical JSON (sorted keys): the one content hash of the package."""
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode("utf-8")).hexdigest()


def config_error(exc: ValidationError, data: object, prefix: str = "") -> ConfigError:
    """The first failing field of `exc` as a `ConfigError` at its dotted path under `prefix`.

    Pydantic appends union member tags to an error's location (`max.int`, `max.float`); walking the validated `data`
    along the location keeps only the segments that name real keys and indices, plus the absent key of a missing
    field. Messages of every error at that path are joined; an enum, type or parsing error at that path appends the
    first such error's input and its type, `(got False: bool)`, before the count of the others, the input abbreviated
    by `reprlib` (a long string, list or mapping, such as a section of the wrong type, keeps the line short); errors at
    other paths are counted.
    """
    errors = exc.errors(include_url=False)
    paths = [_error_path(error, data) for error in errors]
    first = paths[0]
    at_first = [error for error, path in zip(errors, paths, strict=True) if path == first]
    messages = dict.fromkeys(error["msg"] for error in at_first)
    typed = next(
        (error for error in at_first if error["type"] == "enum" or error["type"].endswith(("_type", "_parsing"))), None
    )
    got = "" if typed is None else f" (got {reprlib.repr(typed['input'])}: {type(typed['input']).__name__})"
    others = sum(path != first for path in paths)
    message = "; ".join(messages) + got + (f" (and {others} more error(s))" if others else "")
    return ConfigError(".".join(part for part in (prefix, first) if part), message)


def _error_path(error: ErrorDetails, data: object) -> str:
    parts: list[str] = []
    node: Any = data
    for segment in error["loc"]:
        if not _holds(node, segment):
            if error["type"] == "missing":
                parts.append(str(segment))
            break
        node = node[segment]
        parts.append(str(segment))
    return ".".join(parts)


def _holds(node: object, segment: str | int) -> bool:
    if isinstance(node, dict):
        return segment in node
    return isinstance(node, list) and isinstance(segment, int) and 0 <= segment < len(node)
