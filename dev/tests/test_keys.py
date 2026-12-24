"""The key of a project task run through `produce`, pinned byte for byte: `task_key` shares its parts with the key of a
task over resources, and a pinned value changes only when existing targets would be named differently."""

from dare import Column, DatasetSection, Dtype, Frozen, Role, StreamSection, keys

DATASET = DatasetSection(
    reader="npy", source="synthetic", columns=(Column(name="day", dtype=Dtype.INT64, role=Role.TIME),)
)
STREAM = StreamSection(batch_rows=100, prefetch_batches=2)
FINGERPRINT = (keys.InputStat("/synthetic/a.npy", 1, 1), keys.InputStat("/synthetic/b.npy", 2, 2))
UPSTREAM_KEY = "0123456789abcdef"


class Limits(Frozen):
    ceiling: float = 1.5


class Labels(Frozen):
    names: tuple[str, ...] = ("x", "y")


def test_task_key_pinned() -> None:
    sections = {"zeta": Labels(), "alpha": Limits()}  # given unsorted: the key sorts them by name
    assert keys.task_key(DATASET, STREAM, FINGERPRINT, sections) == "bfe7d75a2d8248cd"
    assert keys.task_key(DATASET, STREAM, UPSTREAM_KEY, {}) == "603ceb06c5f599c9"
