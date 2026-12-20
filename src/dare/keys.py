"""Content-addressed task keys: each key hashes everything its task's output depends on.

`tasks`, `stages.produce` and `dev/scripts/describe.py` compose keys only through these functions.
"""

from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import NamedTuple

from dare.constants import KEY_HEX_CHARS
from dare.readers import build_reader
from dare.schema import DatasetSection, Frozen, PreprocessingSection, StreamSection, canonical_hash


class InputStat(NamedTuple):
    """One input file as a key records it."""

    path: str  # resolved and absolute
    size: int
    mtime_ns: int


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
    """The key of a project task's output: its dataset and stream sections, its link to what it reads, and the
    project's sections by name. The link is the input fingerprint (`stat_inputs` of the files its reader resolves) of a
    task reading a source, or the upstream target's key of a task reading one: a change of any of them, the contract,
    a reader option or the batch size included, gives a new key."""
    link_part = link if isinstance(link, str) else _fingerprint_part(link)
    return _key(
        dataset.content_hash,
        stream.content_hash,
        link_part,
        {name: sections[name].content_hash for name in sorted(sections)},
    )


def target_dir(root: Path, task: str, key: str) -> Path:
    """Where a task's output with this key lives: `<root>/<task>/<key>`."""
    return root / task / key


def _fingerprint_part(fingerprint: tuple[InputStat, ...]) -> list[dict[str, object]]:
    """The fingerprint as a key hashes it: one mapping per input file."""
    return [stat._asdict() for stat in fingerprint]


def _key(*parts: object) -> str:
    return canonical_hash(list(parts))[:KEY_HEX_CHARS]
