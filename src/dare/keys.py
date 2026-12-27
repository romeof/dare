"""Content-addressed task keys: each key hashes everything its task's output depends on.

`tasks`, `stages.produce`, `stages.run_task`, `stages.task_target` and `dev/scripts/describe.py` compose keys only
through these functions.
"""

from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import NamedTuple

from dare.constants import KEY_HEX_CHARS, LINK_FINGERPRINT, LINK_UPSTREAMS
from dare.readers import build_reader
from dare.schema import DatasetSection, Frozen, PreprocessingSection, StreamSection, canonical_hash


class InputStat(NamedTuple):
    """One input file as a key records it."""

    path: str  # resolved and absolute
    size: int
    mtime_ns: int


class Links(NamedTuple):
    """The link of a task reading several upstream targets: the fingerprint of the files of the resources no upstream
    is named for, and the key of each named upstream target by its resource's name."""

    fingerprint: tuple[InputStat, ...]
    upstreams: Mapping[str, str]


def input_fingerprint(dataset: DatasetSection, reading: StreamSection) -> tuple[InputStat, ...]:
    """Every file the dataset's reader resolves, as `stat_inputs` records it: the fingerprint Reading's key hashes."""
    return stat_inputs(build_reader(dataset, reading.batch_rows).resolve())


def stat_inputs(files: Iterable[Path]) -> tuple[InputStat, ...]:
    """Each file's resolved absolute path, size and modification time, sorted by path."""
    stats = sorted((str(path.resolve()), path.stat()) for path in files)
    return tuple(InputStat(path, stat.st_size, stat.st_mtime_ns) for path, stat in stats)


def reading_key(dataset: DatasetSection, reading: StreamSection, fingerprint: tuple[InputStat, ...]) -> str:
    """The key of Reading's output: the dataset and reading sections and `fingerprint`, every resolved input file's
    absolute path, size and modification time (`input_fingerprint`). A change of an input's path, size or modification
    time, or of the contract, an option or a stream setting, gives a new key, as does a moved checkout, since the paths
    are absolute: such a change never reuses a stale output. An edit that keeps an input's size and modification time
    keeps the key."""
    return _key(dataset.content_hash, reading.content_hash, _fingerprint_part(fingerprint))


def preprocessing_key(reading_key: str, section: PreprocessingSection) -> str:
    """The key of Preprocessing's output: its upstream key and its own section."""
    return _key(reading_key, section.content_hash)


def task_key(
    dataset: DatasetSection, stream: StreamSection, link: tuple[InputStat, ...] | str, sections: Mapping[str, Frozen]
) -> str:
    """The key of a project task's output run through `stages.produce`: its dataset and stream sections, its link to
    what it reads, and the project's sections by name. The link is the input fingerprint (`stat_inputs` of the files
    its reader resolves) of a task reading a source, or the upstream target's key of a task reading one: a change of any
    of them, the contract, a reader option or the batch size included, gives a new key."""
    return _key(dataset.content_hash, stream.content_hash, _link_part(link), _section_hashes(sections))


def bundle_key(
    inputs: Mapping[str, Frozen],
    stream: StreamSection,
    link: tuple[InputStat, ...] | str | Links,
    sections: Mapping[str, Frozen],
    relative_to: Mapping[str, str] | None = None,
) -> str:
    """The key of a project task's output run through `stages.run_task`: every resource's section by name (its access
    mode and rules included), the stream section, the link (the fingerprint of every resource's files; the one upstream
    target's key; or, over several upstream targets, `Links`: each named upstream's key and the fingerprint of the
    other resources' files) and the project's sections by name; the order a bundle or its upstreams are written in
    changes nothing. `relative_to` gives, for each resource whose `source` is relative to its upstream target, that
    target's task by the resource's name: two tasks over the same inputs and sections share one key, so without it the
    targets of the two would be one to a task whose `source` does not name the target."""
    tasks = [dict(relative_to)] if relative_to else []  # a part of its own, so every other key keeps its four
    return _key(_section_hashes(inputs), stream.content_hash, _link_part(link), _section_hashes(sections), *tasks)


def target_dir(root: Path, task: str, key: str) -> Path:
    """Where a task's output with this key lives: `<root>/<task>/<key>`."""
    return root / task / key


def _link_part(link: tuple[InputStat, ...] | str | Links) -> str | list[dict[str, object]] | dict[str, object]:
    """A task's link as a key hashes it: an upstream key as given, `Links` as its fingerprint's part beside the
    upstream keys by name, an input fingerprint by `_fingerprint_part` (a `Links` is a tuple too, so it is tested
    first)."""
    if isinstance(link, str):
        return link
    if isinstance(link, Links):
        return {LINK_FINGERPRINT: _fingerprint_part(link.fingerprint), LINK_UPSTREAMS: dict(link.upstreams)}
    return _fingerprint_part(link)


def _section_hashes(sections: Mapping[str, Frozen]) -> dict[str, str]:
    """Each section's content hash by name, in sorted name order."""
    return {name: sections[name].content_hash for name in sorted(sections)}


def _fingerprint_part(fingerprint: tuple[InputStat, ...]) -> list[dict[str, object]]:
    """The fingerprint as a key hashes it: one mapping per input file."""
    return [stat._asdict() for stat in fingerprint]


def _key(*parts: object) -> str:
    return canonical_hash(list(parts))[:KEY_HEX_CHARS]
