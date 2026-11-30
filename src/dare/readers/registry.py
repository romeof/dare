"""The reader registry: readers register by name, and `build_reader` is the one place a reader is made."""

from pydantic import ValidationError

from dare.errors import ConfigError
from dare.readers.base import Reader
from dare.schema import DatasetSection, config_error

REGISTRY: dict[str, type[Reader]] = {}


def register_reader[R: Reader](cls: type[R]) -> type[R]:
    """Class decorator: register `cls` under `cls.name`.

    A duplicate name, a `LIBRARY_ERRORS` that is not a tuple of specific `Exception` subclasses, or an override of a
    final `Reader` method (`typing.final` binds only the type checker, and these methods hold the checks no reader may
    skip) is a programming error raised at import as `ValueError`.
    """
    if cls.name in REGISTRY:
        raise ValueError(f"reader name {cls.name!r} is already registered by {REGISTRY[cls.name].__qualname__}")
    errors = cls.LIBRARY_ERRORS
    if not isinstance(errors, tuple) or not all(_specific(error) for error in errors):
        raise ValueError(f"{cls.__qualname__}.LIBRARY_ERRORS must be a tuple of specific Exception subclasses")
    overridden = _overridden_finals(cls)
    if overridden:
        raise ValueError(f"{cls.__qualname__} must not override the final method(s) {', '.join(overridden)}")
    REGISTRY[cls.name] = cls
    return cls


def build_reader(dataset: DatasetSection, batch_rows: int) -> Reader:
    """The reader `dataset.reader` names, its options validated by its own model; failures are `ConfigError`s."""
    cls = REGISTRY.get(dataset.reader)
    if cls is None:
        names = ", ".join(sorted(REGISTRY))
        raise ConfigError("dataset.reader", f"unknown reader {dataset.reader!r}; registered readers: {names}")
    try:
        options = cls.Options.model_validate(dataset.options)
    except ValidationError as exc:
        raise config_error(exc, dataset.options, "dataset.options") from exc
    return cls(dataset.source, options, dataset.columns, batch_rows)


def _specific(error: object) -> bool:
    return isinstance(error, type) and issubclass(error, Exception) and error is not Exception


def _overridden_finals(cls: type[Reader]) -> list[str]:
    """The `Reader` methods marked `@final` (which sets their `__final__`) that `cls` or one of its bases replaces."""
    return [
        f"{Reader.__name__}.{name}"
        for name, method in vars(Reader).items()
        if getattr(method, "__final__", False) and getattr(cls, name) is not method
    ]
