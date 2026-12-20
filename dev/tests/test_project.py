"""A project on dare through its public API only (`stations.py`): its task configured from files or built in code and
run through `produce`, its payload written by its consumer and published all or nothing, a second task over the first
one's target, and the refusals and located errors a project meets."""

import shutil
from pathlib import Path, PurePath, PureWindowsPath
from typing import Any

import numpy as np
import pytest
import stations
import yaml
from helpers import REPO_ROOT, one_second_later
from numpy.typing import NDArray
from stations import (
    COLUMNS,
    SECTION,
    SUFFIX,
    TASK,
    StationsConsumer,
    StationsReader,
    StationsSection,
    StationsWorkflow,
    run_from_files,
    run_task,
    write_source,
)

from dare import (
    Batch,
    ConfigError,
    DatasetSection,
    OutputsSection,
    Partition,
    ReaderError,
    StreamSection,
    TargetError,
    load_config,
    produce,
    read_manifest,
    register_reader,
    target_dir,
)

BATCH_ROWS = 4
LENGTHS = {"s1": 5, "s2": 3, "s10": 6}  # natural order s1, s2, s10; no length a multiple of the batch size
LABELS = ["s1", "s2", "s10"]
SECOND_TASK = "copy"


class ConsumerFailure(Exception):
    pass


@pytest.fixture
def source(tmp_path: Path) -> Path:
    return write_source(tmp_path / "source", LENGTHS)


def workflow(source: PurePath, out: PurePath, threshold: int = 3, prefetch: int = 0) -> StationsWorkflow:
    """The project's root built in code."""
    return StationsWorkflow(
        dataset=DatasetSection(reader="stations", source=str(source), columns=COLUMNS),
        stream=StreamSection(batch_rows=BATCH_ROWS, prefetch_batches=prefetch),
        outputs=OutputsSection(root=str(out)),
        stations=StationsSection(threshold=threshold),
    )


def reading_from(root: StationsWorkflow, source: Path) -> StationsWorkflow:
    """`root` reading `source` instead."""
    return root.model_copy(update={"dataset": root.dataset.model_copy(update={"source": str(source)})})


def write_yaml(path: Path, data: dict[str, Any]) -> Path:
    path.write_text(yaml.safe_dump(data), encoding="utf-8")
    return path


def base_config(tmp_path: PurePath, source: PurePath) -> dict[str, Any]:
    return {
        "dataset": {
            "reader": "stations",
            "source": str(source),
            "columns": [column.model_dump(mode="json") for column in COLUMNS],
        },
        "stream": {"batch_rows": BATCH_ROWS, "prefetch_batches": 0},
        "outputs": {"root": str(tmp_path / "out")},
        "stations": {"threshold": 1},
    }


def stored(path: Path) -> dict[str, NDArray[Any]]:
    with np.load(path) as archive:
        return {name: archive[name] for name in archive.files}


def expected(source: Path, label: str) -> dict[str, NDArray[Any]]:
    """The source partition `label` as the contract reads it: `count` widened to int64."""
    arrays = stored(source / f"{label}{SUFFIX}")
    return {"time_s": arrays["time_s"], "count": arrays["count"].astype(np.int64), "level": arrays["level"]}


def assert_same(found: dict[str, NDArray[Any]], wanted: dict[str, NDArray[Any]]) -> None:
    assert list(found) == list(wanted)
    for name, array in wanted.items():
        assert found[name].dtype == array.dtype, name
        assert np.array_equal(found[name], array, equal_nan=True), name


def published(out: Path, task: str = TASK) -> list[str]:
    """Every entry of the task's directory under the outputs root: targets and temporary siblings alike."""
    directory = out / task
    return sorted(path.name for path in directory.iterdir()) if directory.exists() else []


def batches(consumer: StationsConsumer) -> list[Batch]:
    """The batches the consumer received, after checking that `finish` came once, last."""
    *calls, (_, last) = consumer.calls
    assert last is None
    found = [batch for _, batch in calls]
    assert all(batch is not None for batch in found)
    return [batch for batch in found if batch is not None]


def test_file_form_reaches_the_task(tmp_path: Path, source: Path) -> None:
    config = write_yaml(tmp_path / "base.yaml", base_config(tmp_path, source))
    overlay = write_yaml(tmp_path / "overlay.yaml", {"stream": {"prefetch_batches": 2}})
    consumer = StationsConsumer()
    manifest = run_from_files(config, [overlay], ["stations.threshold=3"], consumer)
    assert manifest.sections[SECTION] == {"threshold": 3}
    assert manifest.sections["stream"] == {"batch_rows": BATCH_ROWS, "prefetch_batches": 2}
    assert consumer.rows == manifest.rows_out == sum(LENGTHS.values())
    # The same root built in code finds the target the files published: one key, one `produce` call.
    again = StationsConsumer()
    assert run_task(workflow(source, tmp_path / "out", threshold=3, prefetch=2), again) == manifest
    assert again.calls == []


def test_both_forms_spell_every_path_alike(tmp_path: Path) -> None:
    # The key hashes `dataset.source` as written, so both forms must spell it alike. Only a Windows path can show a
    # difference (its `str` and its `as_posix` differ), so one stands in on every platform; loading reads no source.
    project = PureWindowsPath("C:/project")
    config = write_yaml(tmp_path / "base.yaml", base_config(project, project / "source"))
    loaded = load_config(StationsWorkflow, config, [], ["stations.threshold=3"])
    assert loaded == workflow(project / "source", project / "out")


@pytest.mark.parametrize("prefetch", [0, 2])
def test_code_form_feeds_the_consumer_and_publishes(tmp_path: Path, source: Path, prefetch: int) -> None:
    out = tmp_path / "out"
    consumer = StationsConsumer()
    manifest = run_task(workflow(source, out, prefetch=prefetch), consumer)
    target = target_dir(out, TASK, manifest.key)
    (directory,) = {directory for directory, _ in consumer.calls}
    assert directory.parent == target.parent and directory.name.startswith(f"{target.name}.tmp-")
    assert not directory.exists()
    received = batches(consumer)
    assert [(batch.partition, batch.rows) for batch in received] == [
        ("s1", 4),
        ("s1", 1),
        ("s2", 3),
        ("s10", 4),
        ("s10", 2),
    ]
    for batch in received:  # no batch holds rows of two partitions
        assert np.isin(batch["time_s"], expected(source, batch.partition)["time_s"]).all()
    times = np.concatenate([batch["time_s"] for batch in received])
    assert np.array_equal(times, np.arange(sum(LENGTHS.values())))  # every row once, partitions in natural order
    names = ["manifest.json", *(f"{label}{SUFFIX}" for label in LABELS)]
    assert sorted(path.name for path in target.iterdir()) == sorted(names)
    for label in LABELS:
        assert_same(stored(target / f"{label}{SUFFIX}"), expected(source, label))
    assert read_manifest(target) == manifest
    assert manifest.task == TASK and manifest.key == target.name and manifest.upstream_key is None
    assert set(manifest.sections) == {"dataset", "stream", SECTION}
    assert manifest.sections[SECTION] == {"threshold": 3}
    assert manifest.partitions == LABELS
    assert manifest.widened == ["count"]
    assert manifest.rows_in == manifest.rows_out == consumer.rows == sum(LENGTHS.values())
    assert published(out) == [target.name]


class FailingConsumer(StationsConsumer):
    """Raises `error` in its third batch call, after its first archive is written, or in `finish`."""

    def __init__(self, failing: str, error: ConsumerFailure) -> None:
        super().__init__()
        self.failing = failing
        self.error = error

    def consume(self, directory: Path, batch: Batch) -> None:
        super().consume(directory, batch)
        if self.failing == "consume" and len(self.calls) == 3:
            assert (directory / f"s1{SUFFIX}").exists()
            raise self.error

    def finish(self, directory: Path) -> int:
        rows = super().finish(directory)
        if self.failing == "finish":
            raise self.error
        return rows


@pytest.mark.parametrize("prefetch", [0, 2])
@pytest.mark.parametrize("failing", ["consume", "finish"])
def test_consumer_failure_publishes_nothing(tmp_path: Path, source: Path, failing: str, prefetch: int) -> None:
    out = tmp_path / "out"
    error = ConsumerFailure(f"disk full in {failing}")
    with pytest.raises(ConsumerFailure) as caught:
        run_task(workflow(source, out, prefetch=prefetch), FailingConsumer(failing, error))
    assert caught.value is error
    assert published(out) == []


def test_second_run_calls_the_consumer_zero_times(tmp_path: Path, source: Path) -> None:
    root = workflow(source, tmp_path / "out")
    first = run_task(root, StationsConsumer())
    again = StationsConsumer()
    assert run_task(root, again) == first
    assert again.calls == []


def test_a_changed_section_or_input_changes_the_key(tmp_path: Path, source: Path) -> None:
    root = workflow(source, tmp_path / "out")
    first = run_task(root, StationsConsumer())
    section = run_task(root.model_copy(update={"stations": StationsSection(threshold=4)}), StationsConsumer())
    one_second_later(source / f"s2{SUFFIX}")
    changed = run_task(root, StationsConsumer())
    assert len({first.key, section.key, changed.key}) == 3


class TouchingConsumer(StationsConsumer):
    """Moves `path`'s modification time on its first call, while the stream still reads."""

    def __init__(self, path: Path) -> None:
        super().__init__()
        self.path = path

    def consume(self, directory: Path, batch: Batch) -> None:
        if not self.calls:
            one_second_later(self.path)
        super().consume(directory, batch)


def test_an_input_changed_during_the_stream_fails_the_build(tmp_path: Path, source: Path) -> None:
    out = tmp_path / "out"
    touched = source / f"s10{SUFFIX}"
    with pytest.raises(ReaderError, match="the input changed during the run") as caught:
        run_task(workflow(source, out), TouchingConsumer(touched))
    assert caught.value.location.source == str(touched.resolve())
    assert published(out) == []


def test_second_task_reads_the_first_target(tmp_path: Path, source: Path) -> None:
    out = tmp_path / "out"
    root = workflow(source, out)
    first = run_task(root, StationsConsumer())
    upstream = target_dir(out, TASK, first.key)
    consumer = StationsConsumer()
    second = run_task(reading_from(root, upstream), consumer, task=SECOND_TASK, upstream=upstream)
    assert second.upstream_key == first.key
    assert second.partitions == LABELS
    target = target_dir(out, SECOND_TASK, second.key)
    for label in LABELS:
        assert_same(stored(target / f"{label}{SUFFIX}"), stored(upstream / f"{label}{SUFFIX}"))


def test_second_task_key_follows_the_upstream_key(tmp_path: Path, source: Path) -> None:
    # The upstream is copied to one fixed path, so the second task's dataset section stays the same and only the
    # upstream key it links to differs between its two runs.
    out = tmp_path / "out"
    root = workflow(source, out)
    fixed = tmp_path / "upstream"
    second = reading_from(root, fixed)
    keys = []
    for threshold in (3, 4):
        first = run_task(root.model_copy(update={"stations": StationsSection(threshold=threshold)}), StationsConsumer())
        shutil.rmtree(fixed, ignore_errors=True)
        shutil.copytree(target_dir(out, TASK, first.key), fixed)
        manifest = run_task(second, StationsConsumer(), task=SECOND_TASK, upstream=fixed)
        assert manifest.upstream_key == first.key
        keys.append(manifest.key)
    assert keys[0] != keys[1]


def test_second_task_reading_outside_its_upstream_is_refused(tmp_path: Path, source: Path) -> None:
    out = tmp_path / "out"
    root = workflow(source, out)
    upstream = target_dir(out, TASK, run_task(root, StationsConsumer()).key)
    with pytest.raises(ValueError, match="lies outside the upstream target"):
        run_task(root, StationsConsumer(), task=SECOND_TASK, upstream=upstream)
    assert published(out, SECOND_TASK) == []


def test_second_task_under_a_relative_outputs_root(
    tmp_path: Path, source: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    out = Path("out")
    root = workflow(source.relative_to(tmp_path), out)
    upstream = target_dir(out, TASK, run_task(root, StationsConsumer()).key)
    second = run_task(reading_from(root, upstream), StationsConsumer(), task=SECOND_TASK, upstream=upstream)
    assert published(out, SECOND_TASK) == [second.key]


@pytest.mark.parametrize("name", ["dataset", "stream"])
def test_a_section_named_as_the_manifests_own_is_refused(tmp_path: Path, source: Path, name: str) -> None:
    root = workflow(source, tmp_path / "out")
    with pytest.raises(ValueError, match="are the manifest's own"):
        produce(
            task=TASK,
            root=tmp_path / "out",
            dataset=root.dataset,
            stream=root.stream,
            sections={name: root.stations},
            consumer=StationsConsumer(),
        )


@pytest.mark.parametrize("task", ["", ".", "..", "a/b", "a\\b", "c:x"])
def test_a_task_that_is_not_one_plain_name_is_refused(tmp_path: Path, source: Path, task: str) -> None:
    with pytest.raises(ValueError, match="must be one plain name"):
        run_task(workflow(source, tmp_path / "out"), StationsConsumer(), task=task)


class ManifestWriter(StationsConsumer):
    def finish(self, directory: Path) -> int:
        (directory / "manifest.json").write_text("{}", encoding="utf-8")
        return super().finish(directory)


def test_a_consumer_writing_the_manifest_is_refused(tmp_path: Path, source: Path) -> None:
    out = tmp_path / "out"
    with pytest.raises(TargetError, match="the consumer wrote the manifest's file"):
        run_task(workflow(source, out), ManifestWriter())
    assert published(out) == []


@register_reader
class LateStationReader(StationsReader):
    """A source that gains its last station after the first listing: the first listing lacks it, every later one, the
    stream's own included, has it."""

    name = "stations-late"

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._listings = 0

    def _partitions(self) -> tuple[Partition, ...]:
        self._listings += 1
        labels = super()._partitions()
        return labels[:-1] if self._listings == 1 else labels


def test_a_streamed_partition_the_first_listing_lacks_is_refused(tmp_path: Path, source: Path) -> None:
    out = tmp_path / "out"
    root = workflow(source, out)
    late = root.model_copy(update={"dataset": root.dataset.model_copy(update={"reader": "stations-late"})})
    consumer = StationsConsumer()
    with pytest.raises(TargetError, match="partition 's10' arrived, which the source did not list$"):
        run_task(late, consumer)
    # the listed partitions arrived, the unlisted one never did, and `finish` was not called
    assert [batch.partition for _, batch in consumer.calls if batch is not None] == ["s1", "s1", "s2"]
    assert all(batch is not None for _, batch in consumer.calls)
    assert published(out) == []


def test_an_empty_partition_reaches_the_consumer_as_no_batch(tmp_path: Path) -> None:
    source = write_source(tmp_path / "source", {"s1": 5, "s2": 0, "s10": 6})
    out = tmp_path / "out"
    consumer = StationsConsumer()
    manifest = run_task(workflow(source, out), consumer)
    assert [batch.partition for batch in batches(consumer)] == ["s1", "s1", "s10", "s10"]
    assert manifest.partitions == LABELS
    assert manifest.rows_in == manifest.rows_out == 11
    target = target_dir(out, TASK, manifest.key)
    assert not (target / f"s2{SUFFIX}").exists()


def test_located_errors_of_a_project_root(tmp_path: Path, source: Path) -> None:
    data = base_config(tmp_path, source)
    config = write_yaml(tmp_path / "base.yaml", data)
    overlay = write_yaml(tmp_path / "threshold.yaml", {"stations": {"threshold": -1}})
    with pytest.raises(ConfigError) as caught:
        run_from_files(config, [overlay], [], StationsConsumer())
    assert str(caught.value).startswith(f"{overlay}: stations.threshold: ")

    data["dataset"]["options"] = {"memory_map": True}
    optioned = write_yaml(tmp_path / "options.yaml", data)
    with pytest.raises(ConfigError) as caught:
        run_from_files(optioned, [], [], StationsConsumer())
    assert str(caught.value).startswith(f"{optioned}: dataset.options.memory_map: ")

    columns = base_config(tmp_path, source)["dataset"]["columns"]
    duplicate = write_yaml(tmp_path / "duplicate.yaml", {"dataset": {"columns": [*columns, columns[0]]}})
    with pytest.raises(ConfigError) as caught:
        run_from_files(config, [duplicate], [], StationsConsumer())
    assert str(caught.value) == f"{duplicate}: dataset.columns.3.name: duplicate column name 'time_s'"
    assert published(tmp_path / "out") == []


def test_doc_sample_is_the_module() -> None:
    text = (REPO_ROOT / "docs" / "library.md").read_text(encoding="utf-8")
    module = Path(stations.__file__).read_text(encoding="utf-8")
    assert text.count(f"```python\n{module}```\n") == 1
