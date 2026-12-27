"""A project of three tasks on dare's task graph through the public API only (`orchards.py`): run upstream first,
reused, renewed by a changed section or a moved outputs root, and blocked by a failure; the key named before the run
and the rebuild switch; a resource pulled in any order and from another process; what a consumer is told of partition
ends and of a failure; and the project's provenance and `output` in the manifest."""

import dataclasses
import importlib.metadata
import json
import logging
import os
import shutil
import subprocess
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path, PurePath
from typing import Any, NamedTuple

import numpy as np
import orchards
import pytest
import yaml
from helpers import assert_same_arrays
from numpy.typing import NDArray
from orchards import (
    HARVEST,
    HARVEST_COLUMNS,
    READER,
    SUFFIX,
    SUMMARY,
    SUMMARY_FILE,
    WEIGHTS,
    WORKER,
    YIELD_COLUMNS,
    YIELDS,
    HarvestConsumer,
    OrchardsWorkflow,
    WeightsSection,
    YieldsConsumer,
    graph,
    run_harvest,
    run_yields,
    served,
    summary_inputs,
    write_orchards,
)
from test_project import published, stored
from test_resources import errors

from dare import (
    AccessMode,
    Batch,
    ConfigError,
    Consumer,
    DatasetSection,
    GraphError,
    Manifest,
    Outcome,
    OutputsSection,
    Partition,
    ProvenanceError,
    ReaderError,
    Resource,
    Resources,
    Status,
    StreamSection,
    TargetError,
    Task,
    produce,
    read_manifest,
    run_graph,
    run_task,
    target_dir,
    task_target,
)

BATCH_ROWS = 4
SCALE = 1.5
TASKS = (HARVEST, YIELDS, SUMMARY)
LABELS = ["o1", "o2", "o3", "o10"]  # natural order: o10 last
RANGE = {
    "family": "range",
    "column": "kilos",
    "min": 0,
    "max": 100,
}  # drops every row of o3, whose weights are negative
HARVEST_DATA: dict[Partition, dict[str, NDArray[Any]]] = {
    "o1": {
        "day": np.arange(5, dtype=np.int64),
        "tree": np.array([1, 2, 1, 2, 3], dtype=np.int64),
        "kilos": np.array([1.5, 2.0, 2.5, 3.0, 3.5], dtype=np.float32),
    },
    "o2": {
        "day": np.arange(0, dtype=np.int64),
        "tree": np.arange(0, dtype=np.int64),
        "kilos": np.arange(0, dtype=np.float32),
    },
    "o3": {
        "day": np.arange(6, dtype=np.int64),
        "tree": np.arange(6, dtype=np.int64),
        "kilos": -np.arange(1, 7, dtype=np.float32),
    },
    "o10": {
        "day": np.arange(3, dtype=np.int64),
        "tree": np.array([4, 4, 5], dtype=np.int64),
        "kilos": np.array([4.0, 5.0, 6.0], dtype=np.float32),
    },
}
YIELDS_DATA: dict[Partition, dict[str, NDArray[Any]]] = {  # five batches of 4 rows at most: prefetch 2, plus 3
    "o1": {"tree": np.arange(1, 6, dtype=np.int64), "expected": np.array([10, 20, 30, 40, 50], dtype=np.float32)},
    "o2": {"tree": np.array([1, 2], dtype=np.int64), "expected": np.array([5, 7], dtype=np.float32)},
    "o3": {"tree": np.arange(1, 5, dtype=np.int64), "expected": np.array([1, 2, 3, 4], dtype=np.float32)},
    "o10": {"tree": np.array([4, 5, 6], dtype=np.int64), "expected": np.array([100, 200, 300], dtype=np.float32)},
}
TOTALS = {  # each orchard's kept weights scaled by SCALE, beside its expected yield
    "o1": {"harvested": 18.75, "expected": 150.0},
    "o2": {"harvested": 0.0, "expected": 12.0},
    "o3": {"harvested": 0.0, "expected": 10.0},
    "o10": {"harvested": 22.5, "expected": 600.0},
}
ENDS_RULED = [  # o2 has no rows and the rule drops all of o3's: each is ended with no batch before it
    "consume o1 4",
    "consume o1 1",
    "end_partition o1",
    "end_partition o2",
    "end_partition o3",
    "consume o10 3",
    "end_partition o10",
    "finish",
]
ENDS_PLAIN = [
    "consume o1 4",
    "consume o1 1",
    "end_partition o1",
    "end_partition o2",
    "consume o3 4",
    "consume o3 2",
    "end_partition o3",
    "consume o10 3",
    "end_partition o10",
    "finish",
]
BASE_MANIFEST: dict[str, Any] = {  # a manifest as the base wrote it: 17 keys, none for resources
    "task": "harvest",
    "key": "0123456789abcdef",
    "upstream_key": None,
    "output": "/synthetic/out/harvest/0123456789abcdef",
    "sections": {"dataset": {"reader": "orchards", "source": "/synthetic/harvest"}, "stream": {"batch_rows": 4}},
    "section_hashes": {"dataset": "00112233445566ff", "stream": "ffeeddccbbaa9988"},
    "inputs": [{"path": "/synthetic/harvest/o1.npz", "size": 1, "mtime_ns": 1}],
    "git": {"commit": "0123456789abcdef0123456789abcdef01234567", "dirty": False},
    "python": "3.13.0",
    "versions": {"dare": "0.1.0", "numpy": "2.2.0"},
    "rows_in": 8,
    "rows_out": 8,
    "started_at": "2026-12-01T00:00:00+00:00",
    "finished_at": "2026-12-01T00:00:01+00:00",
    "wall_s": 1.0,
    "partitions": ["o1", "o10"],
    "widened": [],
}


class ConsumerFailure(Exception):
    pass


class AbortFailure(Exception):
    pass


class PullFailure(Exception):
    pass


class Recorder:
    """A consumer of every call dare makes, `begin`, `consume`, `end_partition`, `finish` and `abort`, each recorded in
    `events` in order (`consume` with its partition and rows, `end_partition` with its label), `abort` also in
    `aborted` with whether the staging directory exists then. `failing` names the call that raises `error` (`consume`
    at its second batch), `pulling` the call that pulls every partition of the yields resource into `pulled`, and
    `abort` raises `abort_error` when given."""

    def __init__(
        self, failing: str | None = None, *, pulling: str | None = None, abort_error: BaseException | None = None
    ) -> None:
        self.failing = failing
        self.pulling = pulling
        self.abort_error = abort_error
        self.error = ConsumerFailure(f"cannot go on at {failing}")
        self.events: list[str] = []
        self.aborted: list[tuple[bool, BaseException]] = []
        self.batches: list[Batch] = []
        self.pulled: list[Batch] = []
        self._resources: Resources | None = None

    def begin(self, directory: Path, resources: Resources) -> None:
        self._resources = resources
        self._record("begin")

    def consume(self, directory: Path, batch: Batch) -> None:
        self.batches.append(batch)
        self._record("consume", batch.partition, str(batch.rows))

    def end_partition(self, directory: Path, label: Partition) -> None:
        self._record("end_partition", label)

    def finish(self, directory: Path) -> int:
        self._record("finish")
        return sum(batch.rows for batch in self.batches)

    def abort(self, directory: Path, error: BaseException) -> None:
        self.events.append("abort")
        self.aborted.append((directory.is_dir(), error))
        if self.abort_error is not None:
            raise self.abort_error

    def _record(self, call: str, *details: str) -> None:
        self.events.append(" ".join((call, *details)))
        if self.pulling == call:
            resources = served(self._resources)
            self.pulled = [resources.lookup(YIELDS, label) for label in resources.partitions(YIELDS)]
        if self.failing == call and (call != "consume" or len(self.batches) == 2):
            raise self.error


class ManifestWriter(Recorder):
    """A `Recorder` whose `finish` writes the manifest's file, which is dare's."""

    def finish(self, directory: Path) -> int:
        (directory / "manifest.json").write_text("{}", encoding="utf-8")
        return super().finish(directory)


class Collector:
    """A consumer of the base's two calls, keeping the batches; `error`, when given, raised at the first."""

    def __init__(self, error: Exception | None = None) -> None:
        self.error = error
        self.batches: list[Batch] = []

    def consume(self, directory: Path, batch: Batch) -> None:
        if self.error is not None:
            raise self.error
        self.batches.append(batch)

    def finish(self, directory: Path) -> int:
        return sum(batch.rows for batch in self.batches)


class Keeper(Collector):
    """The base's three-method `ResourceConsumer`: a `Collector` counting its `begin` calls."""

    def __init__(self) -> None:
        super().__init__()
        self.begun = 0

    def begin(self, directory: Path, resources: Resources) -> None:
        self.begun += 1


class BrokenPuller:
    """A pulling consumer whose `finish` appends whether the staging directory exists to `seen`, then raises
    `error`."""

    def __init__(self, seen: list[bool], error: Exception) -> None:
        self._seen = seen
        self._error = error

    def begin(self, directory: Path, resources: Resources) -> None:
        """Keeps nothing: `finish` pulls nothing."""

    def consume(self, directory: Path, batch: Batch) -> None:
        """Never called: a pulled task is streamed no batch."""

    def finish(self, directory: Path) -> int:
        self._seen.append(directory.is_dir())
        raise self._error


class Mover(HarvestConsumer):
    """The sample's harvest consumer, moving the working directory to `elsewhere` in `finish`."""

    def __init__(self, section: WeightsSection, elsewhere: Path) -> None:
        super().__init__(section)
        self._elsewhere = elsewhere

    def finish(self, directory: Path) -> int:
        os.chdir(self._elsewhere)
        return super().finish(directory)


class Sources(NamedTuple):
    harvest: Path
    yields: Path


@pytest.fixture
def sources(tmp_path: Path) -> Sources:
    return write_sources(tmp_path)


@pytest.fixture
def isolated_git(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Git calls see no global or system configuration and a neutral identity."""
    empty = tmp_path / "gitconfig"
    empty.write_text("", encoding="utf-8")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(empty))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    for role in ("AUTHOR", "COMMITTER"):
        monkeypatch.setenv(f"GIT_{role}_NAME", "test")
        monkeypatch.setenv(f"GIT_{role}_EMAIL", "test@example.invalid")


def write_sources(directory: Path) -> Sources:
    """The harvest and the yields sources, written in `directory`."""
    return Sources(write_orchards(directory / HARVEST, HARVEST_DATA), write_orchards(directory / YIELDS, YIELDS_DATA))


def orchards_root(
    sources: Sources, out: PurePath, *, prefetch: int = 2, scale: float = SCALE, rules: bool = True
) -> OrchardsWorkflow:
    """The project's root built in code: the harvest streamed, cleaned by the range rule with `rules`, and the yields
    pulled."""
    return OrchardsWorkflow(
        harvest=Resource(
            reader=READER,
            source=str(sources.harvest),
            columns=HARVEST_COLUMNS,
            access=AccessMode.STREAM,
            rules=(RANGE,) if rules else (),
        ),
        yields=Resource(reader=READER, source=str(sources.yields), columns=YIELD_COLUMNS, access=AccessMode.RANDOM),
        stream=StreamSection(batch_rows=BATCH_ROWS, prefetch_batches=prefetch),
        outputs=OutputsSection(root=str(out)),
        weights=WeightsSection(scale=scale),
    )


def moved_to(root: OrchardsWorkflow, out: PurePath) -> OrchardsWorkflow:
    """`root` with its outputs under `out`."""
    return root.model_copy(update={"outputs": OutputsSection(root=str(out))})


def logged(task: Task, log: list[str]) -> Task:
    """`task`, its call appending the task's name to `log` first."""

    def run(targets: Mapping[str, Path]) -> Manifest:
        log.append(task.name)
        return task.run(targets)

    return task._replace(run=run)


def statuses(outcomes: Mapping[str, Outcome]) -> dict[str, Status]:
    return {name: outcome.status for name, outcome in outcomes.items()}


def manifest_of(outcome: Outcome) -> Manifest:
    """The manifest of a task built or reused."""
    assert outcome.manifest is not None
    return outcome.manifest


def said(caplog: pytest.LogCaptureFixture) -> list[str]:
    """The first two words of each line `run_graph` logged, sorted: a task's name and what the run did with it."""
    return sorted(" ".join(record.getMessage().split()[:2]) for record in caplog.records if record.name == "dare.graph")


def harvested(label: Partition) -> dict[str, NDArray[Any]]:
    """The harvest target's archive of `label`: the rows the range rule keeps, their weights scaled."""
    arrays = HARVEST_DATA[label]
    kept = {name: array[arrays["kilos"] >= 0] for name, array in arrays.items()}
    return kept | {"kilos": kept["kilos"] * SCALE}


def run_with_project(
    root: OrchardsWorkflow,
    consumer: Consumer | None = None,
    *,
    code: Path | None = None,
    packages: Sequence[str] = (),
    rebuild: bool = False,
) -> Manifest:
    """The sample's harvest task, its manifest recording the project's repository `code` and `packages`."""
    return run_task(
        task=HARVEST,
        root=Path(root.outputs.root),
        inputs={HARVEST: root.harvest},
        stream=root.stream,
        sections={WEIGHTS: root.weights},
        consumer=HarvestConsumer(root.weights) if consumer is None else consumer,
        rebuild=rebuild,
        code=code,
        packages=packages,
    )


def git(repository: Path, *args: str) -> str:
    """The standard output of `git -C <repository> <args>`, stripped."""
    return subprocess.run(
        ["git", "-C", str(repository), *args], check=True, capture_output=True, text=True
    ).stdout.strip()


def repository(directory: Path, text: str) -> Path:
    """A scratch repository in `directory` holding one file of `text`, committed."""
    directory.mkdir(parents=True)
    (directory / "code.txt").write_text(text, encoding="utf-8")
    for args in (["init", "-q"], ["add", "code.txt"], ["commit", "-q", "-m", "first"]):
        git(directory, *args)
    return directory


def stub_git(directory: Path, marker: Path) -> Path:
    """A `git` in `directory` that appends a line to `marker` and exits 2: `git.cmd` on Windows, elsewhere a shell
    script with the exec bit."""
    directory.mkdir()
    if sys.platform == "win32":
        stub = directory / "git.cmd"
        stub.write_text(f'@echo off\necho called>>"{marker}"\nexit /b 2\n', encoding="utf-8")
        return stub
    stub = directory / "git"
    stub.write_text(f"#!/bin/sh\necho called >> '{marker}'\nexit 2\n", encoding="utf-8")
    stub.chmod(0o755)
    return stub


def test_the_graph_runs_upstream_first_and_then_reuses_every_task(
    tmp_path: Path, sources: Sources, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger="dare.graph")
    root = orchards_root(sources, tmp_path / "out")
    declared = {task.name: task for task in graph(root)}
    log: list[str] = []
    first = run_graph([logged(declared[name], log) for name in (HARVEST, SUMMARY, YIELDS)])  # summary between its reads
    assert sorted(log[:2]) == [HARVEST, YIELDS]
    assert log[2:] == [SUMMARY]
    assert statuses(first) == dict.fromkeys(TASKS, Status.BUILT)
    assert said(caplog) == sorted(f"{name} built:" for name in TASKS)
    harvest, yields, summary = (manifest_of(first[name]) for name in TASKS)
    assert summary.upstream_keys == {HARVEST: harvest.key, YIELDS: yields.key}
    assert json.loads((Path(summary.output) / SUMMARY_FILE).read_text(encoding="utf-8")) == TOTALS
    for label in LABELS:
        assert_same_arrays(stored(Path(harvest.output) / f"{label}{SUFFIX}"), harvested(label))
    caplog.clear()
    again = run_graph(graph(root))
    assert statuses(again) == dict.fromkeys(TASKS, Status.REUSED)
    assert said(caplog) == sorted(f"{name} reused:" for name in TASKS)
    assert manifest_of(again[SUMMARY]) == summary
    assert manifest_of(again[SUMMARY]).upstream_keys == {HARVEST: harvest.key, YIELDS: yields.key}


def test_a_changed_harvest_section_renews_harvest_and_summary_and_reuses_yields(
    tmp_path: Path, sources: Sources
) -> None:
    root = orchards_root(sources, tmp_path / "out")
    first = run_graph(graph(root))
    second = run_graph(graph(root.model_copy(update={"weights": WeightsSection(scale=2.5)})))
    assert statuses(second) == {HARVEST: Status.BUILT, YIELDS: Status.REUSED, SUMMARY: Status.BUILT}
    before, after = ({name: manifest_of(outcomes[name]).key for name in TASKS} for outcomes in (first, second))
    assert after[HARVEST] != before[HARVEST]
    assert after[YIELDS] == before[YIELDS]
    assert after[SUMMARY] != before[SUMMARY]
    assert manifest_of(second[SUMMARY]).upstream_keys == {HARVEST: after[HARVEST], YIELDS: after[YIELDS]}


def test_a_named_resource_outside_its_upstream_target_is_refused(tmp_path: Path, sources: Sources) -> None:
    out = tmp_path / "out"
    root = orchards_root(sources, out)
    outcomes = run_graph(graph(root))
    targets = {name: Path(manifest_of(outcomes[name]).output) for name in (HARVEST, YIELDS)}
    with pytest.raises(ValueError, match="lies outside the upstream target"):
        run_task(
            task=SUMMARY,
            root=out,
            inputs=summary_inputs({HARVEST: sources.harvest, YIELDS: targets[YIELDS]}),
            stream=root.stream,
            sections={},
            consumer=Collector(),
            upstream=targets,
        )
    assert published(out, SUMMARY) == [manifest_of(outcomes[SUMMARY]).key]


def test_a_failed_task_blocks_its_reader_and_publishes_nothing(tmp_path: Path, sources: Sources) -> None:
    out = tmp_path / "out"
    seen: list[bool] = []
    error = PullFailure("the yields index is unreadable")
    with pytest.raises(GraphError) as caught:
        run_graph(graph(orchards_root(sources, out), yields=BrokenPuller(seen, error)))
    outcomes = caught.value.outcomes
    assert statuses(outcomes) == {HARVEST: Status.BUILT, YIELDS: Status.FAILED, SUMMARY: Status.BLOCKED}
    assert seen == [True]
    assert outcomes[YIELDS].error is error
    assert caught.value.__cause__ is error
    assert str(caught.value) == "yields: PullFailure: the yields index is unreadable; blocked: summary"
    assert published(out, HARVEST) == [manifest_of(outcomes[HARVEST]).key]
    assert published(out, YIELDS) == []
    assert published(out, SUMMARY) == []


def test_main_exits_1_with_the_graph_errors_line(
    tmp_path: Path, sources: Sources, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    config = tmp_path / "orchards.yaml"
    config.write_text(
        yaml.safe_dump(orchards_root(sources, tmp_path / "out").model_dump(mode="json")), encoding="utf-8"
    )
    seen: list[bool] = []
    error = PullFailure("the yields index is unreadable")
    monkeypatch.setattr(orchards, "YieldsConsumer", lambda section, batch_rows: BrokenPuller(seen, error))
    with pytest.raises(SystemExit) as caught:
        orchards.main(["--config", str(config)])
    assert caught.value.code == 1
    failure = caught.value.__cause__
    assert isinstance(failure, GraphError)
    assert failure.__cause__ is error
    lines = [
        record.getMessage() for record in caplog.records if (record.name, record.levelno) == ("dare.cli", logging.ERROR)
    ]
    assert lines[-1] == str(failure)
    assert "PullFailure: the yields index is unreadable" in lines[-1]
    assert seen == [True]


def test_a_moved_outputs_root_reuses_the_upstream_tasks_and_renews_their_reader(
    tmp_path: Path, sources: Sources
) -> None:
    root = orchards_root(sources, tmp_path / "out")
    first = run_graph(graph(root))
    moved = (tmp_path / "out").rename(tmp_path / "moved")
    second = run_graph(graph(moved_to(root, moved)))
    assert statuses(second) == {HARVEST: Status.REUSED, YIELDS: Status.REUSED, SUMMARY: Status.BUILT}
    for name in (HARVEST, YIELDS):
        assert manifest_of(second[name]).output == str(moved.resolve() / name / manifest_of(first[name]).key)
    old, new = manifest_of(first[SUMMARY]), manifest_of(second[SUMMARY])
    assert new.key != old.key
    assert new.upstream_keys == old.upstream_keys
    assert new.sections[HARVEST]["source"] == manifest_of(second[HARVEST]).output
    assert published(moved, SUMMARY) == sorted([old.key, new.key])


def test_task_target_names_the_target_before_the_run_and_rebuild_replaces_it(tmp_path: Path, sources: Sources) -> None:
    out = tmp_path / "out"
    root = orchards_root(sources, out)
    target = task_target(
        task=HARVEST, root=out, inputs={HARVEST: root.harvest}, stream=root.stream, sections={WEIGHTS: root.weights}
    )
    assert not target.exists()
    built = run_harvest(root, HarvestConsumer(root.weights))
    assert built.built
    assert target == target_dir(out, HARVEST, built.key)
    stale = target / "stale.txt"
    stale.write_text("left by an earlier build\n", encoding="utf-8")
    rebuilt = run_harvest(root, HarvestConsumer(root.weights), rebuild=True)
    assert rebuilt.built
    assert rebuilt.key == built.key
    assert not stale.exists()
    reused = run_harvest(root, HarvestConsumer(root.weights))
    assert not reused.built
    assert reused == rebuilt
    assert published(out, HARVEST) == [built.key]


def test_a_downstream_task_has_a_key_once_its_upstream_targets_exist(tmp_path: Path, sources: Sources) -> None:
    out = tmp_path / "out"
    root = orchards_root(sources, out)
    targets = {
        HARVEST: task_target(
            task=HARVEST, root=out, inputs={HARVEST: root.harvest}, stream=root.stream, sections={WEIGHTS: root.weights}
        ),
        YIELDS: task_target(task=YIELDS, root=out, inputs={YIELDS: root.yields}, stream=root.stream, sections={}),
    }

    def summary_target() -> Path:
        return task_target(
            task=SUMMARY, root=out, inputs=summary_inputs(targets), stream=root.stream, sections={}, upstream=targets
        )

    with pytest.raises(ReaderError, match="source not found"):
        summary_target()
    outcomes = run_graph(graph(root))
    assert {name: Path(manifest_of(outcomes[name]).output) for name in targets} == targets
    assert summary_target() == target_dir(out, SUMMARY, manifest_of(outcomes[SUMMARY]).key)


def test_pulling_reads_every_partition_whole_in_any_order_and_from_another_process(
    tmp_path: Path, sources: Sources
) -> None:
    root = orchards_root(sources, tmp_path / "out")
    cut = Collector()
    dataset = DatasetSection(reader=READER, source=str(sources.yields), columns=YIELD_COLUMNS)
    produce(task="cut", root=tmp_path / "cut", dataset=dataset, stream=root.stream, sections={}, consumer=cut)
    assert len(cut.batches) >= root.stream.prefetch_batches + 2  # so a stream opened on the pulled path would block
    pulling = YieldsConsumer(root.yields, root.stream.batch_rows)
    first = run_yields(root, pulling)
    target = Path(first.output)
    assert pulling.pulled == LABELS[::-1]
    for label in LABELS:
        assert_same_arrays(stored(target / f"{label}{SUFFIX}"), YIELDS_DATA[label])
    assert_same_arrays(stored(target / WORKER / f"{LABELS[0]}{SUFFIX}"), YIELDS_DATA[LABELS[0]])
    assert first.partitions == LABELS
    assert first.rows_in == 0
    assert first.rows_out == sum(len(arrays["tree"]) for arrays in YIELDS_DATA.values())
    assert not (target / "report.json").exists()
    in_order = YieldsConsumer(root.yields, root.stream.batch_rows, reverse=False)
    second = run_yields(root, in_order, rebuild=True)
    assert in_order.pulled == LABELS
    assert second.built
    assert second.output == first.output
    times = dataclasses.replace(second, started_at=first.started_at, finished_at=first.finished_at, wall_s=first.wall_s)
    assert times == first
    assert read_manifest(target) == second


def test_a_pulled_resource_beside_a_streamed_one_is_refused(tmp_path: Path, sources: Sources) -> None:
    root = orchards_root(sources, tmp_path / "out")
    with pytest.raises(ConfigError) as caught:
        run_task(
            task="both",
            root=tmp_path / "out",
            inputs={HARVEST: root.harvest, YIELDS: root.yields},
            stream=root.stream,
            sections={},
            consumer=Keeper(),
        )
    assert str(caught.value) == "inputs.yields.access: a task is driven by one resource: 'harvest' already does"


@pytest.mark.parametrize("rebuild", [False, True])
def test_a_pulled_resource_needs_a_resource_consumer(tmp_path: Path, sources: Sources, rebuild: bool) -> None:
    out = tmp_path / "out"
    root = orchards_root(sources, out)
    message = "resource 'yields' is pulled: its consumer, streamed nothing, must be a ResourceConsumer"

    def pull_plainly() -> Manifest:
        return run_task(
            task=YIELDS,
            root=out,
            inputs={YIELDS: root.yields},
            stream=root.stream,
            sections={},
            consumer=Collector(),
            rebuild=rebuild,
        )

    with pytest.raises(ValueError, match=message):
        pull_plainly()
    assert published(out, YIELDS) == []
    built = run_yields(root, YieldsConsumer(root.yields, root.stream.batch_rows))
    with pytest.raises(ValueError, match=message):
        pull_plainly()
    assert published(out, YIELDS) == [built.key]
    assert read_manifest(Path(built.output)) == built


@pytest.mark.parametrize("prefetch", [0, 2])
@pytest.mark.parametrize(("rules", "expected"), [(True, ENDS_RULED), (False, ENDS_PLAIN)])
def test_every_listed_partition_is_ended_in_listing_order(
    tmp_path: Path, sources: Sources, rules: bool, expected: list[str], prefetch: int
) -> None:
    recorder = Recorder()
    run_harvest(orchards_root(sources, tmp_path / "out", prefetch=prefetch, rules=rules), recorder)
    assert recorder.events == ["begin", *expected]


@pytest.mark.parametrize("prefetch", [0, 2])
@pytest.mark.parametrize("failing", ["reader", "begin", "consume", "end_partition", "finish"])
def test_a_failure_is_told_to_abort_once_while_the_directory_exists(
    tmp_path: Path, sources: Sources, failing: str, prefetch: int
) -> None:
    if failing == "reader":
        (sources.harvest / f"o3{SUFFIX}").write_bytes(b"not an archive")
    recorder = Recorder(None if failing == "reader" else failing)
    expected = ReaderError if failing == "reader" else ConsumerFailure
    with pytest.raises(expected) as caught:
        run_harvest(orchards_root(sources, tmp_path / "out", prefetch=prefetch), recorder)
    if failing != "reader":
        assert caught.value is recorder.error
    assert recorder.aborted == [(True, caught.value)]
    assert recorder.events[-1] == "abort"
    assert recorder.events.count("abort") == 1
    assert published(tmp_path / "out", HARVEST) == []


def test_an_abort_failure_is_noted_on_the_runs_error(
    tmp_path: Path, sources: Sources, caplog: pytest.LogCaptureFixture
) -> None:
    recorder = Recorder("consume", abort_error=AbortFailure("cannot clean up"))
    with pytest.raises(ConsumerFailure) as caught:
        run_harvest(orchards_root(sources, tmp_path / "out"), recorder)
    assert caught.value is recorder.error
    note = "the consumer's abort failed: AbortFailure('cannot clean up')"
    assert caught.value.__notes__ == [note]
    assert errors(caplog) == [note]
    assert published(tmp_path / "out", HARVEST) == []


@pytest.mark.parametrize("kind", [KeyboardInterrupt, SystemExit])
def test_an_interrupt_raised_by_abort_propagates_in_the_errors_place(
    tmp_path: Path, sources: Sources, caplog: pytest.LogCaptureFixture, kind: type[BaseException]
) -> None:
    interrupt = kind("stopped while aborting")
    recorder = Recorder("consume", abort_error=interrupt)
    with pytest.raises(kind) as caught:
        run_harvest(orchards_root(sources, tmp_path / "out"), recorder)
    assert caught.value is interrupt
    assert interrupt.__context__ is recorder.error
    assert not hasattr(interrupt, "__notes__")
    assert not hasattr(recorder.error, "__notes__")
    assert errors(caplog) == []
    assert published(tmp_path / "out", HARVEST) == []


@pytest.mark.parametrize("kind", [KeyboardInterrupt, SystemExit])
def test_an_interrupt_raised_by_abort_stops_the_graph(
    tmp_path: Path, sources: Sources, kind: type[BaseException]
) -> None:
    root = orchards_root(sources, tmp_path / "out")
    other = root.model_copy(update={"weights": WeightsSection(scale=2.0)})  # a key of its own, so `t` builds
    interrupt = kind("stopped while aborting")
    log: list[str] = []
    tasks = [
        Task("s", lambda targets: run_harvest(root, HarvestConsumer(root.weights))),
        Task("t", lambda targets: run_harvest(other, Recorder("consume", abort_error=interrupt))),
        Task("e", lambda targets: run_harvest(root, HarvestConsumer(root.weights)), reads=("s",)),
    ]
    with pytest.raises(kind) as caught:
        run_graph([logged(task, log) for task in tasks])
    assert caught.value is interrupt
    assert not hasattr(interrupt, "__notes__")
    assert log == ["s", "t"]


def test_a_finish_that_writes_the_manifests_file_is_refused_without_abort(tmp_path: Path, sources: Sources) -> None:
    recorder = ManifestWriter()
    with pytest.raises(TargetError, match="the consumer wrote the manifest's file, which is dare's"):
        run_harvest(orchards_root(sources, tmp_path / "out"), recorder)
    assert recorder.events == ["begin", *ENDS_RULED]
    assert published(tmp_path / "out", HARVEST) == []


def test_a_pulling_consumer_is_told_begin_and_finish_only(tmp_path: Path, sources: Sources) -> None:
    recorder = Recorder(pulling="finish")
    run_yields(orchards_root(sources, tmp_path / "out"), recorder)
    assert recorder.events == ["begin", "finish"]
    assert [batch.partition for batch in recorder.pulled] == LABELS


@pytest.mark.parametrize("pulling", ["begin", "finish"])
def test_a_failed_pull_is_told_to_abort_once(tmp_path: Path, sources: Sources, pulling: str) -> None:
    (sources.yields / f"o3{SUFFIX}").write_bytes(b"not an archive")
    recorder = Recorder(pulling=pulling)
    with pytest.raises(ReaderError) as caught:
        run_yields(orchards_root(sources, tmp_path / "out"), recorder)
    assert recorder.events == (["begin", "abort"] if pulling == "begin" else ["begin", "finish", "abort"])
    assert recorder.aborted == [(True, caught.value)]
    assert published(tmp_path / "out", YIELDS) == []


def test_produce_tells_partition_ends_and_a_failure(tmp_path: Path, sources: Sources) -> None:
    root = orchards_root(sources, tmp_path / "out")
    dataset = DatasetSection(reader=READER, source=str(sources.harvest), columns=HARVEST_COLUMNS)

    def produced(consumer: Consumer, out: Path) -> Manifest:
        return produce(task=HARVEST, root=out, dataset=dataset, stream=root.stream, sections={}, consumer=consumer)

    told = Recorder()
    produced(told, tmp_path / "out")
    assert told.events == ENDS_PLAIN  # no `begin`: it is `run_task`'s alone
    failing = Recorder("consume")
    with pytest.raises(ConsumerFailure) as caught:
        produced(failing, tmp_path / "failed")
    assert caught.value is failing.error
    assert failing.aborted == [(True, failing.error)]
    assert failing.events[-1] == "abort"
    assert published(tmp_path / "failed", HARVEST) == []


def test_two_and_three_method_consumers_run_as_before(tmp_path: Path, sources: Sources) -> None:
    root = orchards_root(sources, tmp_path / "out")
    plain, keeper = Collector(), Keeper()
    first = run_harvest(root, plain)
    second = run_harvest(moved_to(root, tmp_path / "other"), keeper)
    assert keeper.begun == 1
    assert [(batch.partition, batch.rows) for batch in plain.batches] == [("o1", 4), ("o1", 1), ("o10", 3)]
    for found, wanted in zip(keeper.batches, plain.batches, strict=True):
        assert_same_arrays(dict(found), dict(wanted))
    assert first.rows_out == second.rows_out == 8
    failing = Collector(ConsumerFailure("cannot go on"))
    with pytest.raises(ConsumerFailure) as caught:
        run_harvest(moved_to(root, tmp_path / "failed"), failing)
    assert caught.value is failing.error
    assert published(tmp_path / "failed", HARVEST) == []


@pytest.mark.usefixtures("isolated_git")
def test_the_manifest_records_the_projects_repository_and_packages(tmp_path: Path, sources: Sources) -> None:
    repo = repository(tmp_path / "repo", "v1\n")
    commit = git(repo, "rev-parse", "HEAD")
    root = orchards_root(sources, tmp_path / "out")
    versions = {"numpy": importlib.metadata.version("numpy")}
    built = run_with_project(root, code=repo, packages=("numpy",))
    assert built.project == {"git": {"commit": commit, "dirty": False}, "versions": versions}
    assert read_manifest(Path(built.output)).project == built.project
    (repo / "code.txt").write_text("v2\n", encoding="utf-8")
    reused = run_with_project(root, code=repo, packages=("numpy",))
    assert not reused.built
    assert reused.project == built.project  # a reused target keeps the state of its build
    rebuilt = run_with_project(root, code=repo, packages=("numpy",), rebuild=True)
    assert rebuilt.project == {"git": {"commit": commit, "dirty": True}, "versions": versions}


@pytest.mark.usefixtures("isolated_git")
def test_a_relative_code_is_resolved_at_the_call(
    tmp_path: Path, sources: Sources, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = repository(tmp_path / "repo", "v1\n")
    elsewhere = tmp_path / "elsewhere"
    other = repository(elsewhere / "repo", "another\n")  # what `repo` names once the consumer has moved
    monkeypatch.chdir(tmp_path)
    root = orchards_root(sources, tmp_path / "out")
    manifest = run_with_project(root, Mover(root.weights, elsewhere), code=Path("repo"))
    assert Path.cwd() == elsewhere.resolve()
    assert manifest.project["git"]["commit"] == git(repo, "rev-parse", "HEAD")
    assert git(repo, "rev-parse", "HEAD") != git(other, "rev-parse", "HEAD")


@pytest.mark.parametrize(
    ("code", "packages", "message"),
    [
        ("missing", (), "missing: no such directory"),
        ("code.txt", (), "code.txt: no such directory"),
        (None, ("absent-distribution",), "package 'absent-distribution' is not installed"),
    ],
)
def test_a_project_that_cannot_be_recorded_is_refused_before_any_source_is_read(
    tmp_path: Path, code: str | None, packages: tuple[str, ...], message: str
) -> None:
    (tmp_path / "code.txt").write_text("not a directory\n", encoding="utf-8")
    absent = Sources(tmp_path / "absent" / HARVEST, tmp_path / "absent" / YIELDS)
    with pytest.raises(ProvenanceError, match=message):
        run_with_project(
            orchards_root(absent, tmp_path / "out"), code=None if code is None else tmp_path / code, packages=packages
        )
    assert published(tmp_path / "out", HARVEST) == []


@pytest.mark.usefixtures("isolated_git")
def test_a_reused_target_runs_no_git(tmp_path: Path, sources: Sources, monkeypatch: pytest.MonkeyPatch) -> None:
    repo = repository(tmp_path / "repo", "v1\n")
    root = orchards_root(sources, tmp_path / "out")
    built = run_with_project(root, code=repo)
    marker = tmp_path / "git-called"
    stub = stub_git(tmp_path / "stub", marker)
    monkeypatch.setenv("PATH", f"{stub.parent}{os.pathsep}{os.environ['PATH']}")
    found = shutil.which("git")
    assert found is not None
    assert Path(found) == stub
    reused = run_with_project(root, code=repo)
    assert not reused.built
    assert reused == built
    assert not marker.exists()
    assert subprocess.run([found], check=False).returncode == 2  # the stub would have left its marker
    assert marker.exists()


def test_a_stored_built_flag_is_read_as_reused(tmp_path: Path, sources: Sources) -> None:
    root = orchards_root(sources, tmp_path / "out")
    built = run_harvest(root, HarvestConsumer(root.weights))
    path = Path(built.output) / "manifest.json"
    written = json.loads(path.read_text(encoding="utf-8"))
    assert set(written) == {*BASE_MANIFEST, "resources"}  # no `built`, and no empty field the base lacks
    path.write_text(json.dumps({**written, "built": True}), encoding="utf-8")
    assert not run_harvest(root, HarvestConsumer(root.weights)).built


def test_a_manifest_the_base_wrote_loads(tmp_path: Path) -> None:
    assert len(BASE_MANIFEST) == 17
    target = tmp_path / "target"
    target.mkdir()
    (target / "manifest.json").write_text(json.dumps(BASE_MANIFEST), encoding="utf-8")
    manifest = read_manifest(target)
    assert {name: getattr(manifest, name) for name in BASE_MANIFEST} == BASE_MANIFEST
    loaded = (
        manifest.resources,
        manifest.upstream_keys,
        manifest.project,
        manifest.built,
        manifest.upstream_tasks,
        manifest.converted,
    )
    assert loaded == ({}, {}, {}, False, {}, [])


@pytest.mark.parametrize("through", ["run_task", "produce"])
@pytest.mark.parametrize("relative", [False, True])
def test_output_names_the_target_resolved_where_it_is_now(
    tmp_path: Path, sources: Sources, monkeypatch: pytest.MonkeyPatch, relative: bool, through: str
) -> None:
    monkeypatch.chdir(tmp_path)

    def run(name: str) -> Manifest:
        out = Path(name) if relative else tmp_path / name
        root = orchards_root(sources, out)
        if through == "run_task":
            return run_harvest(root, HarvestConsumer(root.weights))
        dataset = DatasetSection(reader=READER, source=str(sources.harvest), columns=HARVEST_COLUMNS)
        return produce(
            task=HARVEST,
            root=out,
            dataset=dataset,
            stream=root.stream,
            sections={WEIGHTS: root.weights},
            consumer=HarvestConsumer(root.weights),
        )

    first = run("out")
    assert first.output == str(tmp_path.resolve() / "out" / HARVEST / first.key)
    (tmp_path / "out").rename(tmp_path / "moved")
    again = run("moved")
    assert not again.built
    assert again.key == first.key
    assert again.output == str(tmp_path.resolve() / "moved" / HARVEST / first.key)
