"""Configuration loading: a base file, overlays merged in order, `--set` overrides, then validation against a root
model, dare's `Workflow` or a project's own.

Every failure is a `ConfigError` naming the source that supplied the offending value: a file, `--set`, or the merged
config when no single source did (a missing key). Validation, the cross-field checks and, for every dataset section,
resource and bundle of resources of the root, the reader lookup, its options and the column contract, the bundle's and
the rules' checks, and the lookup of every top-level logging section's format all run here, before any task object
exists.
"""

import copy
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import yaml
from pydantic import ValidationError

from dare.constants import LOGGING_FORMAT, LOOKUP_BATCH_ROWS, MERGED_SOURCE, SET_SOURCE
from dare.errors import ConfigError
from dare.inputs import Resource, build_resource, build_resources, check_bundle
from dare.logconfig import formatter
from dare.readers import build_reader
from dare.schema import DatasetSection, Frozen, LoggingSection, Workflow, config_error

_HINT = "; every rule family is a list: change rules through an overlay"


def load_workflow(config: Path, overlays: Sequence[Path], sets: Sequence[str]) -> Workflow:
    """The validated workflow of `config`, each overlay merged over it in order, then each `--set dotted.key=value`:
    `load_config` of dare's own root model."""
    return load_config(Workflow, config, overlays, sets)


def load_config[M: Frozen](model: type[M], config: Path, overlays: Sequence[Path], sets: Sequence[str]) -> M:
    """The validated root `model` of `config`, each overlay merged over it in order, then each `--set dotted.key=value`.

    Mappings merge recursively; lists and scalars replace. A failure is raised as a `ConfigError` rendered
    `<source>: <dotted.path>: <message>`. The reader of every top-level field holding a `DatasetSection` is built here
    at that field's path (its name looked up, its options validated, the column contract checked), then dropped, so an
    unknown reader name, a bad option or a bad contract fails with its located source before any task exists. A
    top-level `Resource` is built with its rules (`<field>.rules`); a top-level non-empty mapping of resources is one
    task's bundle, checked to be driven by exactly one of them, streamed or pulled, each built at `<field>.<name>`
    (resources several tasks share are separate top-level fields). A top-level `LoggingSection`'s format must be
    registered (`logconfig.register_format`), else it fails at `<field>.format`.
    """
    merged = _Merged()
    for path in (config, *overlays):
        merged.merge(_read(path), str(path))
    for item in sets:
        merged.set(item)
    try:
        root = model.model_validate(merged.data)
    except ValidationError as exc:
        raise merged.locate(config_error(exc, merged.data)) from exc
    except ConfigError as exc:
        raise merged.locate(exc) from exc
    for name, value in root:
        try:
            _check_field(value, name)
        except ConfigError as exc:
            raise merged.locate(exc) from exc
    return root


def _check_field(value: object, path: str) -> None:
    """The load-time build of a top-level field at `path`: a resource, then a bundle of resources, then a dataset
    section (a `Resource` is one, so it is tested first, else its rules would go unchecked); a logging section's format
    is looked up."""
    if isinstance(value, Resource):
        build_resource(value, LOOKUP_BATCH_ROWS, path)
    elif isinstance(value, Mapping) and value and all(isinstance(item, Resource) for item in value.values()):
        check_bundle(value, path)
        build_resources(value, LOOKUP_BATCH_ROWS, path)
    elif isinstance(value, DatasetSection):
        build_reader(value, LOOKUP_BATCH_ROWS, path=path)
    elif isinstance(value, LoggingSection):
        formatter(value.format, f"{path}.{LOGGING_FORMAT}")


class _Merged:
    """The merged mapping and, per leaf dotted path, the source that last set it."""

    def __init__(self) -> None:
        self.data: dict[str, Any] = {}
        self._sources: list[str] = []
        self._origins: dict[str, int] = {}

    def merge(self, incoming: Mapping[str, Any], source: str) -> None:
        self._sources.append(source)
        self._merge(self.data, copy.deepcopy(incoming), "", len(self._sources) - 1)

    def set(self, item: str) -> None:
        """Set one mapping leaf to a YAML scalar, creating missing intermediate mappings."""
        key, separator, text = item.partition("=")
        if not separator or not key:
            raise ConfigError("", f"expected dotted.key=value, got {item!r}", SET_SOURCE)
        value = _scalar(text, key)
        self._sources.append(SET_SOURCE)
        parts = key.split(".")
        node = self.data
        for depth, part in enumerate(parts[:-1]):
            child = node.setdefault(part, {})
            if not isinstance(child, dict):
                path = ".".join(parts[: depth + 1])
                raise ConfigError(path, f"holds a {_kind(child)}, which --set cannot address into{_HINT}", SET_SOURCE)
            node = child
        self._replace(node, parts[-1], value, key, len(self._sources) - 1)

    def locate(self, error: ConfigError) -> ConfigError:
        """`error` re-labelled with the source of its path."""
        return ConfigError(error.path, error.message, self._origin(error.path))

    def _merge(self, target: dict[str, Any], incoming: Mapping[str, Any], prefix: str, origin: int) -> None:
        for key, value in incoming.items():
            path = f"{prefix}{key}"
            current = target.get(key)
            if isinstance(value, dict) and isinstance(current, dict):
                self._merge(current, value, f"{path}.", origin)
            else:
                self._replace(target, key, value, path, origin)

    def _replace(self, target: dict[str, Any], key: str, value: object, path: str, origin: int) -> None:
        """Replace a node: the origins of the old node and everything below it go, so a node whose kind changes
        (a scalar or null replaced by a mapping, or the reverse) keeps no stale origin."""
        for recorded in [recorded for recorded in self._origins if recorded == path or recorded.startswith(f"{path}.")]:
            del self._origins[recorded]
        target[key] = value
        self._record(value, path, origin)

    def _record(self, value: object, path: str, origin: int) -> None:
        if isinstance(value, dict):
            for key, child in value.items():
                self._record(child, f"{path}.{key}", origin)
        else:
            self._origins[path] = origin

    def _origin(self, path: str) -> str:
        """The source of the longest recorded prefix of `path`; else, of the entries below `path`, the one applied last
        (an unknown key holding a mapping is reported at the key alone); else the merged config (a missing key)."""
        parts = path.split(".") if path else []
        for size in range(len(parts), 0, -1):
            origin = self._origins.get(".".join(parts[:size]))
            if origin is not None:
                return self._sources[origin]
        below = [origin for recorded, origin in self._origins.items() if not path or recorded.startswith(f"{path}.")]
        return self._sources[max(below)] if below else MERGED_SOURCE


def _read(path: Path) -> dict[str, Any]:
    """One configuration file as a mapping; read in binary, so the YAML parser decodes it and reports bad bytes."""
    try:
        with path.open("rb") as file:
            data = yaml.safe_load(file)
    except OSError as exc:
        raise ConfigError("", f"cannot read the file: {exc.strerror or exc}", str(path)) from exc
    except yaml.YAMLError as exc:
        raise ConfigError("", _yaml_message(exc), str(path)) from exc
    if not isinstance(data, dict):
        raise ConfigError("", f"the top level must be a mapping, not {_kind(data)}", str(path))
    return data


def _scalar(text: str, key: str) -> object:
    try:
        value = yaml.safe_load(text)
    except yaml.YAMLError as exc:
        raise ConfigError(key, _yaml_message(exc), SET_SOURCE) from exc
    if isinstance(value, dict | list):
        raise ConfigError(key, f"the value must be a YAML scalar, not a {_kind(value)}{_HINT}", SET_SOURCE)
    return value


def _yaml_message(exc: yaml.YAMLError) -> str:
    if isinstance(exc, yaml.MarkedYAMLError) and exc.problem_mark is not None:
        mark = exc.problem_mark
        return f"YAML syntax error at line {mark.line + 1}, column {mark.column + 1}: {exc.problem}"
    return " ".join(f"YAML error: {exc}".split())


def _kind(value: object) -> str:
    if value is None:
        return "null"
    if isinstance(value, dict):
        return "mapping"
    return "list" if isinstance(value, list) else "scalar"
