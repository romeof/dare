"""The reader registry: readers register by name, and `build_reader` is the one place a configured reader is made
(dare's reader of its own targets is built by `storage`, which reads a layout, not a configured format)."""

import importlib
from collections.abc import Collection

from pydantic import ValidationError

from dare.constants import SECTION_DATASET
from dare.errors import ConfigError
from dare.readers.base import PartitionedReader, Reader
from dare.schema import DatasetSection, check_columns, config_error

REGISTRY: dict[str, type[Reader]] = {}
BUILTIN_MODULES = {  # reader name -> the module whose import registers it; its own checks run at that import
    "arrow": "dare.readers.arrow",
    "csv": "dare.readers.delimited",
    "hdf5": "dare.readers.hdf5",
    "jsonl": "dare.readers.jsonl",
    "npy": "dare.readers.npy",
    "parquet": "dare.readers.parquet",
    "root": "dare.readers.root",
}


def register_reader[R: Reader](cls: type[R]) -> type[R]:
    """Class decorator: register `cls` under `cls.name`. A built-in reader is one `BUILTIN_MODULES` line naming its
    module, which registers it at that module's first import: by the registry when a workflow first names it, or by
    any direct import; a plugin's module registers it when imported.

    A duplicate name, a built-in's included whether or not its module is loaded, a `LIBRARY_ERRORS` that is not a
    tuple of specific `Exception` subclasses, an override of a final method of `Reader` or `PartitionedReader`
    (`typing.final` binds only the type checker, and these methods hold the checks no reader may skip), or a partition
    hook (`_partitions`, `_iter_partition`) overridden by a reader that does not derive from `PartitionedReader` (its
    stream would not read the partitions it lists) is a programming error raised at that import as `ValueError`.
    """
    builtin = BUILTIN_MODULES.get(cls.name)
    if builtin is not None and cls.__module__ != builtin:
        raise ValueError(f"reader name {cls.name!r} is already registered by the built-in module {builtin}")
    if cls.name in REGISTRY:
        raise ValueError(f"reader name {cls.name!r} is already registered by {REGISTRY[cls.name].__qualname__}")
    errors = cls.LIBRARY_ERRORS
    if not isinstance(errors, tuple) or not all(_specific(error) for error in errors):
        raise ValueError(f"{cls.__qualname__}.LIBRARY_ERRORS must be a tuple of specific Exception subclasses")
    overridden = _overridden_finals(cls)
    if overridden:
        raise ValueError(f"{cls.__qualname__} must not override the final method(s) {', '.join(overridden)}")
    hooks = _partition_hooks(cls)
    if hooks and not issubclass(cls, PartitionedReader):
        raise ValueError(
            f"{cls.__qualname__} overrides {', '.join(hooks)}: a partitioned reader derives from "
            f"{PartitionedReader.__name__}"
        )
    REGISTRY[cls.name] = cls
    return cls


def build_reader(dataset: DatasetSection, batch_rows: int, path: str = SECTION_DATASET) -> Reader:
    """The reader `dataset.reader` names, its built-in module imported on first use, its options validated by its own
    model. A section whose `source` is still relative to an upstream target is refused first (`DatasetSection.unbound`):
    its reader would look for it under the working directory. The column contract is checked before the lookup
    (`check_columns`), each column's dtype against the reader's `DTYPES` after the options, and the built reader's
    declarations after it: a column declared widened is an int column of the contract, one declared converted any
    column of it, and none is declared both. A configuration failure is a `ConfigError` at its dotted path under
    `path`, the section's own; a built-in whose library is not installed raises that `ImportError`."""
    if dataset.unbound:
        raise ConfigError(
            f"{path}.source",
            "the source is relative to an upstream target, known only in a run: build the reader from the section "
            "Resources.section returns there",
        )
    columns = check_columns(dataset.columns, f"{path}.columns")
    cls = REGISTRY.get(dataset.reader)
    if cls is None and dataset.reader in BUILTIN_MODULES:
        importlib.import_module(BUILTIN_MODULES[dataset.reader])
        cls = REGISTRY[dataset.reader]
    if cls is None:
        names = ", ".join(reader_names())
        raise ConfigError(f"{path}.reader", f"unknown reader {dataset.reader!r}; registered readers: {names}")
    try:
        options = cls.Options.model_validate(dataset.options)
    except ValidationError as exc:
        raise config_error(exc, dataset.options, f"{path}.options") from exc
    for index, column in enumerate(dataset.columns):
        if column.dtype not in cls.DTYPES:
            readable = ", ".join(sorted(cls.DTYPES))
            raise ConfigError(
                f"{path}.columns.{index}.dtype",
                f"reader {cls.name!r} does not read {column.dtype} columns; it reads {readable}",
            )
    reader = cls(dataset.source, options, dataset.columns, batch_rows)
    widened, converted = reader.widened(), reader.converted()
    integers = {name for name, column in columns.items() if column.numpy_dtype.kind == "i"}
    _check_declared(widened, integers, f"{path}.columns", "widened, which is no int column of the contract")
    _check_declared(converted, columns, f"{path}.columns", "converted, which is no column of the contract")
    _check_declared(converted, columns.keys() - widened, f"{path}.columns", "both widened and converted")
    return reader


def reader_names() -> list[str]:
    """Every name a workflow may use: the built-ins, loaded or not, and every registered plugin."""
    return sorted(REGISTRY.keys() | BUILTIN_MODULES.keys())


def _specific(error: object) -> bool:
    return isinstance(error, type) and issubclass(error, Exception) and error is not Exception


def _overridden_finals(cls: type[Reader]) -> list[str]:
    """The methods of `cls`'s bases marked `@final` (which sets their `__final__`) that `cls` or another of its bases
    replaces, each named by the base defining it."""
    return [
        f"{base.__name__}.{name}"
        for base in cls.__mro__[1:]
        for name, method in vars(base).items()
        if getattr(method, "__final__", False) and getattr(cls, name) is not method
    ]


def _partition_hooks(cls: type[Reader]) -> list[str]:
    """The partition hooks of `Reader` that `cls` or one of its bases replaces."""
    return [
        f"{Reader.__name__}.{hook.__name__}"
        for hook in (Reader._partitions, Reader._iter_partition)
        if getattr(cls, hook.__name__) is not hook
    ]


def _check_declared(declared: frozenset[str], admitted: Collection[str], path: str, refusal: str) -> None:
    """Every column a reader declares is one of `admitted`; the first that is not, in name order, is a `ConfigError`
    at `path`, the contract's, saying `refusal` of it."""
    for name in sorted(declared):
        if name not in admitted:
            raise ConfigError(path, f"the reader declares {name!r} {refusal}")
