"""Configuration loading: a base file, overlays merged in order, `--set` overrides, then validation against a root
model, dare's `Workflow` or a project's own.

Every failure is a `ConfigError` naming the source that supplied the offending value: a file, `--set`, or the merged
config when no single source did (a missing key). Validation, the cross-field checks and, for every top-level dataset
section and resource and every bundle of resources of the root, nested in a section or not, the reader lookup, its
options and the column contract, a source stated relative to its upstream target, the bundle's and the rules' checks,
and the lookup of every top-level logging section's format all run here, before any task object exists.
"""

import copy
from collections.abc import Iterable, Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, RootModel, ValidationError

from dare.constants import LOGGING_FORMAT, LOOKUP_BATCH_ROWS, MERGED_SOURCE, SET_SOURCE
from dare.errors import ConfigError
from dare.inputs import Resource, bind_source, bind_sources, build_resource, build_resources, check_bundle
from dare.logconfig import formatter
from dare.readers import build_reader
from dare.schema import DatasetSection, Frozen, LoggingSection, Workflow, config_error

_HINT = "; every rule family is a list: change rules through an overlay"
_STAND_IN = Path()  # for the upstream target a run names: a source bound to it is checked, never read


def load_workflow(config: Path, overlays: Sequence[Path], sets: Sequence[str]) -> Workflow:
    """The validated workflow of `config`, each overlay merged over it in order, then each `--set dotted.key=value`:
    `load_config` of dare's own root model."""
    return load_config(Workflow, config, overlays, sets)


def load_config[M: Frozen](model: type[M], config: Path, overlays: Sequence[Path], sets: Sequence[str]) -> M:
    """The validated root `model` of `config`, each overlay merged over it in order, then each `--set dotted.key=value`.

    Mappings merge recursively; lists and scalars replace; a mapping a YAML anchor shares, put at keys that held no
    mapping yet, stays one mapping, so an overlay or `--set` into one alias changes every alias and moves the source of
    each. A failure is raised as a `ConfigError` rendered `<source>: <dotted.path>: <message>`. The reader of every
    top-level field holding a `DatasetSection` is built here at that field's path (its name looked up, its options
    validated, the column contract checked), then dropped, so an unknown reader name, a bad option or a bad contract
    fails with its located source before any task exists. A top-level `Resource` is built with its rules
    (`<field>.rules`); a non-empty mapping of resources, a top-level field or nested below one through sections and
    mappings, never a list, is one task's bundle, checked to be driven by exactly one of them, streamed or pulled, each
    built at its dotted path, `<field>.<name>` or `<section>.<bundle>.<name>` (resources several tasks share are
    separate top-level fields); a lone resource, dataset or logging section nested there is checked where it runs. A
    resource whose `source` is relative to its upstream target is built as any other, that `source` checked as written,
    since the target is known only in a run. A top-level `LoggingSection`'s format must be registered
    (`logconfig.register_format`), else it fails at `<field>.format`.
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
    try:
        for name, value in root:
            _check_field(value, name)
        entered: dict[int, object] = {id(root): root}
        for name, value in _own_values(root):
            _check_nested(value, name, entered)
    except ConfigError as exc:
        raise merged.locate(exc) from exc
    return root


def _check_field(value: object, path: str) -> None:
    """The load-time check of one value the root yields, at `path` and no deeper, since the root yields the properties
    it has cached beside its fields: a resource built with its rules, a `source` relative to its upstream target bound
    to a stand-in (a `Resource` is a `DatasetSection`, so it is tested first, else its rules would go unchecked), a
    dataset section's reader, a logging section's format, or a bundle."""
    if isinstance(value, Resource):
        build_resource(bind_source(value, _STAND_IN, path), LOOKUP_BATCH_ROWS, path)
    elif isinstance(value, DatasetSection):
        build_reader(value, LOOKUP_BATCH_ROWS, path=path)
    elif isinstance(value, LoggingSection):
        formatter(value.format, f"{path}.{LOGGING_FORMAT}")
    else:
        _check_mapping(value, path)


def _check_nested(value: object, path: str, entered: dict[int, object]) -> None:
    """Every bundle below a field's value checked at its own dotted path under `path`, reached through model fields,
    extras and mapping values, never a sequence. `entered` holds the values entered so far by id, the root first: none
    is entered again, since a validator may link a section to the one that holds it."""
    children: Iterable[tuple[str, object]]
    if isinstance(value, RootModel):
        children = [(path, value.root)]  # a root model's value sits at the model's own path
    elif isinstance(value, BaseModel):
        children = [(f"{path}.{name}", child) for name, child in _own_values(value)]
    elif isinstance(value, Mapping):
        children = [(f"{path}.{name}", child) for name, child in value.items()]
    else:
        return
    if id(value) in entered:
        return
    entered[id(value)] = value
    for at, child in children:
        _check_mapping(child, at)
        _check_nested(child, at, entered)


def _check_mapping(value: object, path: str) -> None:
    """A non-empty mapping of resources checked as one task's bundle at `path`; any other value passes, a mapping typed
    `Any` included, which holds no `Resource`."""
    if isinstance(value, Mapping) and value and all(isinstance(item, Resource) for item in value.values()):
        check_bundle(value, path)
        build_resources(bind_sources(value, dict.fromkeys(value, _STAND_IN), path), LOOKUP_BATCH_ROWS, path)


def _own_values(model: BaseModel) -> Iterator[tuple[str, object]]:
    """What `model` was given, by name: its fields' values, then its extras, which a typed `__pydantic_extra__`
    validates, resources included. The fields are read from the instance: its iteration, which a model may override,
    yields the properties it has cached too, and a deprecated field warns when read as an attribute."""
    fields = type(model).model_fields
    yield from ((name, value) for name, value in vars(model).items() if name in fields)
    yield from (model.model_extra or {}).items()


class _Merged:
    """The merged mapping and, per leaf dotted path, the source that last set it. A mapping a YAML anchor shares is one
    node at several paths, a list item's included, and a source that changes it is recorded at each."""

    def __init__(self) -> None:
        self.data: dict[str, Any] = {}
        self._sources: list[str] = []
        self._origins: dict[str, int] = {}

    def merge(self, incoming: Mapping[str, Any], source: str) -> None:
        self._sources.append(source)
        self._merge(self.data, copy.deepcopy(incoming), len(self._sources) - 1)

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
        self._replace(node, parts[-1], value, self._places(node), len(self._sources) - 1)

    def locate(self, error: ConfigError) -> ConfigError:
        """`error` re-labelled with the source of its path."""
        return ConfigError(error.path, error.message, self._origin(error.path))

    def _merge(self, target: dict[str, Any], incoming: Mapping[str, Any], origin: int) -> None:
        places: list[str] | None = None  # taken once for all the keys replaced: the walk covers the merged data
        for key, value in incoming.items():
            current = target.get(key)
            if isinstance(value, dict) and isinstance(current, dict):
                self._merge(current, value, origin)
                places = None  # a child that sits elsewhere too may have gained or lost `target` there, in a list
            else:
                if places is None:
                    places = self._places(target)
                self._replace(target, key, value, places, origin)

    def _places(self, node: dict[str, Any]) -> list[str]:
        """Every place that holds `node`, as the prefix of its keys' dotted paths."""
        # The root mapping is created in `__init__` and never inserted below itself: it sits at the root alone.
        return [""] if node is self.data else list(_held(self.data, node, "", frozenset()))

    def _replace(self, target: dict[str, Any], key: str, value: object, places: list[str], origin: int) -> None:
        """Replace a node at every one of `places`, those that hold `target`: the origins of the old node and everything
        below it go, so a node whose kind changes (a scalar or null replaced by a mapping, or the reverse) keeps no
        stale origin."""
        target[key] = value
        for prefix in places:
            path = f"{prefix}{key}"
            below = f"{path}."
            for recorded in [recorded for recorded in self._origins if recorded == path or recorded.startswith(below)]:
                del self._origins[recorded]
            self._record(value, path, origin)

    def _record(self, value: object, path: str, origin: int) -> None:
        if isinstance(value, dict):
            for key, child in value.items():
                self._record(child, f"{path}.{key}", origin)
        else:
            self._origins[path] = origin

    def _origin(self, path: str) -> str:
        """The source recorded at `path`; else, of the entries below it, the one applied last (an unknown key holding a
        mapping is reported at the key alone); else that of its longest recorded prefix; else the merged config (a
        missing key). The entries below come before a prefix: a list item changed through a YAML anchor has entries of
        its own, while the list's keeps the file that set the list."""
        exact = self._origins.get(path)
        if exact is not None:
            return self._sources[exact]
        below = [origin for recorded, origin in self._origins.items() if not path or recorded.startswith(f"{path}.")]
        if below:
            return self._sources[max(below)]
        parts = path.split(".")
        for size in range(len(parts) - 1, 0, -1):
            origin = self._origins.get(".".join(parts[:size]))
            if origin is not None:
                return self._sources[origin]
        return MERGED_SOURCE


def _held(
    value: dict[Any, Any] | list[Any], node: dict[str, Any], prefix: str, ancestors: frozenset[int]
) -> Iterator[str]:
    """Every place `node` holds in `value`, as the prefix of its keys' dotted paths: `prefix` where `value` is the node,
    else with each mapping key or list index on the way added, closed by a dot. No node is entered again on its own
    descent (`ancestors`, the ids of the nodes above), `node` itself included, so none of its places lies below another:
    an anchored mapping may hold itself through a list."""
    if value is node:
        yield prefix
        return
    children: Iterable[tuple[object, object]] = value.items() if isinstance(value, dict) else enumerate(value)
    inner = ancestors | {id(value)}
    for key, child in children:
        if isinstance(child, dict | list) and id(child) not in inner:  # a scalar holds nothing
            yield from _held(child, node, f"{prefix}{key}.", inner)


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
