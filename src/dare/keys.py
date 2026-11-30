"""Content-addressed task keys: each key hashes everything its task's output depends on.

`tasks` and `scripts/describe.py` compose keys only through these functions.
"""

from pathlib import Path

from dare.constants import KEY_HEX_CHARS
from dare.readers import build_reader
from dare.schema import DatasetSection, PreprocessingSection, StreamSection, canonical_hash


def reading_key(dataset: DatasetSection, reading: StreamSection) -> str:
    """The key of Reading's output: the dataset and reading sections and the input fingerprint, every resolved file's
    absolute path, size and modification time. A changed input, contract, option or stream setting gives a new key;
    a moved checkout too, since the paths are absolute."""
    files = build_reader(dataset, reading.batch_rows).resolve()
    stats = sorted((str(path.resolve()), path.stat()) for path in files)
    fingerprint = [{"path": path, "size": stat.st_size, "mtime_ns": stat.st_mtime_ns} for path, stat in stats]
    return _key(dataset.content_hash, reading.content_hash, fingerprint)


def preprocessing_key(reading_key: str, section: PreprocessingSection) -> str:
    """The key of Preprocessing's output: its upstream key and its own section."""
    return _key(reading_key, section.content_hash)


def target_dir(root: Path, task: str, key: str) -> Path:
    """Where a task's output with this key lives: `<root>/<task>/<key>`."""
    return root / task / key


def _key(*parts: object) -> str:
    return canonical_hash(list(parts))[:KEY_HEX_CHARS]
