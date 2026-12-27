"""Upstream targets of `run_task`. Several of them, its mapping form: the key over each named upstream's key beside the
fingerprint of the other resources' files, pinned; the mapping checked before any source is resolved; each named
resource read from inside its own target; a mixed link, the manifest listing every file and the build checking the
fingerprinted ones; and, under both link forms, the manifest naming each upstream target's task. A source relative to
its upstream target: its task reused after the outputs root moves, its key, which alone holds the upstream task,
pinned, its refusals at their dotted paths, at load and in a run, and its files read by a worker process."""

import json
import multiprocessing
import os
import re
from collections.abc import Generator, Iterable, Mapping
from pathlib import Path
from typing import Any

import pytest
import yaml
from helpers import Register, assert_same_arrays, one_second_later
from numpy.typing import NDArray
from orchards import (
    HARVEST,
    HARVEST_COLUMNS,
    READER,
    SUFFIX,
    WEIGHTS,
    WORKER_TIMEOUT_S,
    YIELD_COLUMNS,
    YIELDS,
    HarvestConsumer,
    YieldsConsumer,
    graph,
    read_in_child,
    run_harvest,
    run_yields,
)
from test_keys import STREAM
from test_project import published, stored
from test_protocol import LABELS, Collector, Sources, manifest_of, orchards_root, statuses, write_sources

from dare import (
    AccessMode,
    Batch,
    Column,
    ConfigError,
    Consumer,
    Dtype,
    Frozen,
    Manifest,
    Partition,
    PartitionedReader,
    ReaderError,
    Resource,
    Resources,
    Role,
    Status,
    Task,
    build_reader,
    load_config,
    read_manifest,
    run_graph,
    run_task,
    target_dir,
    task_target,
)
from dare.inputs import bind_source
from dare.keys import InputStat, Links, bundle_key

COLUMNS = (Column(name="day", dtype=Dtype.INT64, role=Role.TIME),)
BUNDLE = {
    "readings": Resource(reader="npy", source="up1/readings", columns=COLUMNS, access=AccessMode.STREAM),
    "gauges": Resource(reader="npy", source="up2/gauges", columns=COLUMNS, access=AccessMode.LOOKUP),
}
U, G = "0123456789abcdef", "fedcba9876543210"  # two upstream keys
TASK = "joined"
LATER = "later"  # the task whose source is relative to the harvest's target
# Quoted by the guides, as `run_later` is; `test_guides.py` checks the quotes.
RELATIVE = """\
inputs:
  harvest:
    reader: orchards
    source: .  # the upstream target itself; `parts/a` is a path inside it
    relative_to_upstream: true
    access: stream
    columns:
      - {name: day, dtype: int64, role: time, unit: D}
      - {name: tree, dtype: int64, role: key}
      - {name: kilos, dtype: float32, role: value, unit: kg}
"""
NO_TARGET = "inputs.harvest.relative_to_upstream: no upstream target is named for this resource"
NOT_INSIDE = "expected a path relative to the upstream target, without '..', got"


class BundleWorkflow(Frozen):
    """A root whose one task reads the bundle `inputs`, as the example configures it."""

    inputs: dict[str, Resource]


class LoneWorkflow(Frozen):
    """A root holding the example's resource as a field of its own."""

    harvest: Resource


class Toucher(Collector):
    """A consumer moving `path`'s modification time at its first batch, while the stream still reads."""

    def __init__(self, path: Path) -> None:
        super().__init__()
        self._path = path

    def consume(self, directory: Path, batch: Batch) -> None:
        if not self.batches:
            one_second_later(self._path)
        super().consume(directory, batch)


class Holder(Collector):
    """A consumer keeping the `Resources` object of its run."""

    def begin(self, directory: Path, resources: Resources) -> None:
        self.resources = resources


class Delegator(Holder):
    """A consumer pulling every orchard of the harvest whole into `pulled`; a spawned process, moved to the directory
    `elsewhere` before it reads, writes each one again through a reader it builds from the section the run binds."""

    def __init__(self, elsewhere: Path) -> None:
        super().__init__()
        self._elsewhere = elsewhere
        self.pulled: dict[Partition, dict[str, NDArray[Any]]] = {}

    def finish(self, directory: Path) -> int:
        section = self.resources.section(HARVEST)
        with multiprocessing.get_context("spawn").Pool(1, os.chdir, (self._elsewhere,)) as pool:
            for label in self.resources.partitions(HARVEST):
                self.pulled[label] = dict(self.resources.lookup(HARVEST, label))
                work = (section, STREAM.batch_rows, label, directory)
                pool.apply_async(read_in_child, work).get(timeout=WORKER_TIMEOUT_S)
        return len(self.pulled)


class StrayReader(PartitionedReader):
    """A reader finding a file beside its source, as one that follows a link inside it would. A task refused for that
    file neither lists the source nor reads it."""

    name = "stray"

    def _find(self) -> Iterable[Path]:
        return (Path(self.source).with_name("beside"),)

    def _partitions(self) -> tuple[Partition, ...]:
        raise AssertionError("the refused source was listed")

    def _iter_partition(self, label: Partition) -> Generator[Any, None, None]:
        raise AssertionError("the refused source was read")


@pytest.fixture
def sources(tmp_path: Path) -> Sources:
    return write_sources(tmp_path)


def mixed(harvested: Path, sources: Sources) -> dict[str, Resource]:
    """A bundle streaming the harvest's target, `harvested`, and looking up the yields' source, which is no target."""
    return {
        HARVEST: Resource(reader=READER, source=str(harvested), columns=HARVEST_COLUMNS, access=AccessMode.STREAM),
        YIELDS: Resource(reader=READER, source=str(sources.yields), columns=YIELD_COLUMNS, access=AccessMode.LOOKUP),
    }


def test_the_key_of_each_link_form_is_pinned() -> None:
    fingerprint = (InputStat("/synthetic/a.npy", 1, 1),)
    reversed_bundle = dict(reversed(BUNDLE.items()))
    assert bundle_key(BUNDLE, STREAM, U, {}) == "9bd8ec53e59d9e3f"  # one upstream, the `Path` form: the base's key
    assert bundle_key(BUNDLE, STREAM, Links(fingerprint, {"readings": U}), {}) == "90220ca01fb9fbb7"
    assert bundle_key(BUNDLE, STREAM, Links((), {"gauges": G, "readings": U}), {}) == "abd1ef7f74f02175"
    assert bundle_key(reversed_bundle, STREAM, Links((), {"readings": U, "gauges": G}), {}) == "abd1ef7f74f02175"
    assert (
        bundle_key(BUNDLE, STREAM, Links((), {"gauges": "fedcba9876543211", "readings": U}), {}) == "1741c6af73af5a9b"
    )


@pytest.mark.parametrize(
    ("upstream", "message"),
    [
        ({}, "an upstream mapping names at least one resource; a task without upstream passes None"),
        (
            {"absent": Path("absent")},
            "the upstream mapping names ['absent'], which the bundle lacks; its resources: harvest",
        ),
    ],
)
def test_an_upstream_mapping_is_checked_before_any_source_is_resolved(
    tmp_path: Path, upstream: dict[str, Path], message: str
) -> None:
    absent = Resource(reader=READER, source=str(tmp_path / "absent"), columns=HARVEST_COLUMNS, access=AccessMode.STREAM)
    with pytest.raises(ValueError) as caught:
        run_task(
            task=TASK,
            root=tmp_path / "out",
            inputs={HARVEST: absent},
            stream=STREAM,
            sections={},
            consumer=Collector(),
            upstream=upstream,
        )
    assert str(caught.value) == message


def test_each_named_resource_is_read_from_inside_its_own_target(tmp_path: Path, sources: Sources) -> None:
    out = tmp_path / "out"
    root = orchards_root(sources, out)
    targets = {
        HARVEST: Path(run_harvest(root, HarvestConsumer(root.weights)).output),
        YIELDS: Path(run_yields(root, YieldsConsumer(root.yields, root.stream.batch_rows)).output),
    }
    crossed = {  # each resource inside a named target, but the other's
        HARVEST: Resource(reader=READER, source=str(targets[YIELDS]), columns=YIELD_COLUMNS, access=AccessMode.STREAM),
        YIELDS: Resource(
            reader=READER, source=str(targets[HARVEST]), columns=HARVEST_COLUMNS, access=AccessMode.LOOKUP
        ),
    }
    with pytest.raises(ValueError, match=f"lies outside the upstream target {re.escape(str(targets[HARVEST]))}"):
        run_task(
            task=TASK, root=out, inputs=crossed, stream=root.stream, sections={}, consumer=Collector(), upstream=targets
        )


def test_a_mixed_link_lists_every_file_in_the_manifest(tmp_path: Path, sources: Sources) -> None:
    out = tmp_path / "out"
    root = orchards_root(sources, out)
    harvested = Path(run_harvest(root, HarvestConsumer(root.weights)).output)
    manifest = run_task(
        task=TASK,
        root=out,
        inputs=mixed(harvested, sources),
        stream=root.stream,
        sections={},
        consumer=Collector(),
        upstream={HARVEST: harvested},
    )
    assert manifest.upstream_keys == {HARVEST: harvested.name}
    assert manifest.upstream_key is None
    files = [harvested / f"{label}{SUFFIX}" for label in LABELS] + [
        sources.yields / f"{label}{SUFFIX}" for label in LABELS
    ]
    assert [entry["path"] for entry in manifest.inputs] == [str(path.resolve()) for path in files]


def within(harvested: Path) -> dict[str, Resource]:
    """A bundle streaming the harvest's target, `harvested`, and looking it up again: both inside that one target."""
    return {
        HARVEST: Resource(reader=READER, source=str(harvested), columns=HARVEST_COLUMNS, access=AccessMode.STREAM),
        "again": Resource(reader=READER, source=str(harvested), columns=HARVEST_COLUMNS, access=AccessMode.LOOKUP),
    }


@pytest.mark.parametrize("mapped", [False, True], ids=["target", "mapping"])
def test_the_manifest_names_each_upstream_targets_task(tmp_path: Path, sources: Sources, mapped: bool) -> None:
    """Under one upstream target every resource maps to its task, under a mapping each named resource: a name that
    enters no key while every source is a path of its own, so the harvest's manifest naming another task keeps the later
    task's target, and the rebuild records that name. The harvest, which reads no target, writes no such field."""
    out = tmp_path / "out"
    root = orchards_root(sources, out)
    harvested = Path(run_harvest(root, HarvestConsumer(root.weights)).output)
    written = json.loads((harvested / "manifest.json").read_text(encoding="utf-8"))
    assert "upstream_tasks" not in written
    inputs = mixed(harvested, sources) if mapped else within(harvested)
    upstream: Path | dict[str, Path] = {HARVEST: harvested} if mapped else harvested
    names = [HARVEST] if mapped else [HARVEST, "again"]

    def run(rebuild: bool) -> Manifest:
        return run_task(
            task=TASK,
            root=out,
            inputs=inputs,
            stream=root.stream,
            sections={},
            consumer=Collector(),
            upstream=upstream,
            rebuild=rebuild,
        )

    first = run(rebuild=False)
    target = target_dir(out, TASK, first.key)
    assert first.upstream_tasks == dict.fromkeys(names, HARVEST)
    assert read_manifest(target) == first
    (harvested / "manifest.json").write_text(json.dumps({**written, "task": "renamed"}), encoding="utf-8")
    assert task_target(task=TASK, root=out, inputs=inputs, stream=root.stream, sections={}, upstream=upstream) == target
    renamed = run(rebuild=True)
    assert renamed.key == first.key
    assert renamed.upstream_tasks == dict.fromkeys(names, "renamed")


def test_a_fingerprinted_file_changed_during_the_stream_fails_the_build(tmp_path: Path, sources: Sources) -> None:
    out = tmp_path / "out"
    root = orchards_root(sources, out)
    harvested = Path(run_harvest(root, HarvestConsumer(root.weights)).output)
    touched = sources.yields / f"o2{SUFFIX}"
    with pytest.raises(ReaderError, match="the input changed during the run") as caught:
        run_task(
            task=TASK,
            root=out,
            inputs=mixed(harvested, sources),
            stream=root.stream,
            sections={},
            consumer=Toucher(touched),
            upstream={HARVEST: harvested},
        )
    assert caught.value.location.source == str(touched.resolve())
    assert published(out, TASK) == []


def run_later(
    root: Path, inputs: Mapping[str, Resource], upstream: Path | Mapping[str, Path] | None, consumer: Consumer
) -> Manifest:
    """A later task over `upstream`: the harvest's target, or a mapping that names it for the resource `harvest`."""
    return run_task(
        task=LATER,
        root=root,
        inputs=inputs,
        stream=STREAM,
        sections={},
        consumer=consumer,
        upstream=upstream,
    )


def example(**changes: object) -> Resource:
    """The resource `RELATIVE` configures, `changes` set over its fields."""
    return Resource.model_validate(yaml.safe_load(RELATIVE)["inputs"][HARVEST] | changes)


def given(target: Path, mapped: bool) -> Path | dict[str, Path]:
    """The harvest's target `target` as an `upstream`, alone or in a mapping."""
    return {HARVEST: target} if mapped else target


@pytest.mark.parametrize("mapped", [False, True], ids=["target", "mapping"])
@pytest.mark.parametrize("relative", [True, False], ids=["relative", "absolute"])
def test_a_moved_outputs_root_reuses_a_task_with_a_relative_source(
    tmp_path: Path, sources: Sources, relative: bool, mapped: bool
) -> None:
    """The later task of a chain whose first task reads outside the outputs root. Once the root moves, a source relative
    to the harvest's target keeps the later task's key and target, while one naming that target's path gives a new key.
    The manifest keeps the section as configured and names the files by the paths they had at the build."""

    def chain(out: Path) -> list[Task]:
        harvest, *_ = graph(orchards_root(sources, out))

        def later(targets: Mapping[str, Path]) -> Manifest:
            target = targets[HARVEST]
            resource = example() if relative else example(source=str(target), relative_to_upstream=False)
            return run_later(out, {HARVEST: resource}, given(target, mapped), Collector())

        return [harvest, Task(LATER, later, reads=(HARVEST,))]

    first = run_graph(chain(tmp_path / "out"))
    moved = (tmp_path / "out").rename(tmp_path / "moved")
    second = run_graph(chain(moved))
    assert statuses(second) == {HARVEST: Status.REUSED, LATER: Status.REUSED if relative else Status.BUILT}
    old, new = manifest_of(first[LATER]), manifest_of(second[LATER])
    assert (new.key == old.key) is relative
    assert published(moved, LATER) == sorted({old.key, new.key})
    assert new.sections[HARVEST]["source"] == ("." if relative else manifest_of(second[HARVEST]).output)
    harvested = Path(manifest_of(first[HARVEST]).output)
    assert [entry["path"] for entry in old.inputs] == [str(harvested / f"{label}{SUFFIX}") for label in LABELS]


@pytest.mark.parametrize("mapped", [False, True], ids=["target", "mapping"])
def test_two_upstream_tasks_of_one_key_are_told_apart(tmp_path: Path, sources: Sources, mapped: bool) -> None:
    """A key hashes no task name, so two tasks over the same inputs and sections share one, and a relative source names
    neither of their targets: the upstream task in the later task's key keeps what it built over one from being reused
    over the other."""
    out = tmp_path / "out"
    root = orchards_root(sources, out)
    targets = [
        Path(
            run_task(
                task=task,
                root=out,
                inputs={HARVEST: root.harvest},
                stream=root.stream,
                sections={WEIGHTS: root.weights},
                consumer=HarvestConsumer(root.weights),
            ).output
        )
        for task in (HARVEST, "second")
    ]
    assert targets[0].name == targets[1].name
    later = [run_later(out, {HARVEST: example()}, given(target, mapped), Collector()) for target in targets]
    assert [manifest.built for manifest in later] == [True, True]
    assert [manifest.upstream_tasks for manifest in later] == [{HARVEST: HARVEST}, {HARVEST: "second"}]


def test_a_resource_beside_a_relative_one_keeps_its_path(tmp_path: Path, sources: Sources) -> None:
    """Under one upstream target, beside a relative source: a resource naming the target's path adds no task to the key,
    and a file it names outside the target is refused as in a bundle without a relative source."""
    out = tmp_path / "out"
    root = orchards_root(sources, out)
    harvested = Path(run_harvest(root, HarvestConsumer(root.weights)).output)
    inputs = within(harvested) | {HARVEST: example()}
    target = task_target(task=LATER, root=out, inputs=inputs, stream=STREAM, sections={}, upstream=harvested)
    assert target.name == bundle_key(inputs, STREAM, harvested.name, {}, {HARVEST: HARVEST})
    with pytest.raises(ValueError) as caught:
        run_later(out, within(sources.harvest) | {HARVEST: example()}, harvested, Collector())
    outside = (sources.harvest / f"{LABELS[0]}{SUFFIX}").resolve()
    assert str(caught.value) == (
        f"{outside} lies outside the upstream target {harvested}, whose key would not cover it"
    )


@pytest.mark.parametrize(
    ("source", "named", "message"),
    [
        (".", None, NO_TARGET),
        (".", "again", NO_TARGET),
        *(
            (source, HARVEST, f"inputs.harvest.source: {NOT_INSIDE} {source!r}")
            for source in ("/elsewhere", "..", "../beside", "within/../beside")
        ),
    ],
)
def test_a_relative_source_is_refused_before_any_read(
    tmp_path: Path, source: str, named: str | None, message: str
) -> None:
    """Without an upstream target, with one named for another resource only, and, over an absent target, a source that
    could lie outside it: each refused before any file is looked for."""
    absent = tmp_path / "absent"
    out = tmp_path / "out"
    upstream = None if named is None else {named: absent}
    with pytest.raises(ConfigError) as caught:
        run_later(out, within(absent) | {HARVEST: example(source=source)}, upstream, Collector())
    assert str(caught.value) == message
    assert not out.exists()


def test_a_relative_source_is_bound_normalized_inside_the_target(tmp_path: Path) -> None:
    """What a reader gets for a path inside the target, however it is spelled; the section hashes the spelling."""
    spelled = [example(source=source) for source in ("parts/a", "parts/a/", "./parts//a")]
    bound = [bind_source(resource, tmp_path, "inputs.harvest") for resource in spelled]
    assert {resource.source for resource in bound} == {str(tmp_path.resolve() / "parts" / "a")}
    assert not any(resource.unbound for resource in bound)
    assert len({resource.content_hash for resource in spelled}) == len(spelled)


@pytest.mark.parametrize("mapped", [False, True], ids=["target", "mapping"])
def test_a_file_outside_the_target_is_refused_at_its_source(
    tmp_path: Path, sources: Sources, register: Register, mapped: bool
) -> None:
    out = tmp_path / "out"
    root = orchards_root(sources, out)
    harvested = Path(run_harvest(root, HarvestConsumer(root.weights)).output)
    stray = example(reader=register(StrayReader).name)
    with pytest.raises(ConfigError) as caught:
        run_later(out, {HARVEST: stray}, given(harvested, mapped), Collector())
    assert str(caught.value) == (
        f"inputs.harvest.source: {harvested.with_name('beside')} lies outside the upstream target {harvested}, whose "
        "key would not cover it"
    )
    assert published(out, LATER) == []


def test_a_worker_reads_the_files_the_task_binds(
    tmp_path: Path, sources: Sources, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The working directory holds files of the target's names, the harvest's own source, and the worker works in
    another, so a source left relative would read other rows, or none."""
    out = tmp_path / "out"
    root = orchards_root(sources, out)
    harvested = Path(run_harvest(root, HarvestConsumer(root.weights)).output)
    monkeypatch.chdir(sources.harvest)
    upstream = Path(os.path.relpath(harvested))
    pulled = example(access=AccessMode.RANDOM)
    consumer = Delegator(sources.yields)
    manifest = run_later(out, {HARVEST: pulled}, upstream, consumer)
    assert consumer.resources.section(HARVEST).source == str(harvested.resolve())
    assert list(consumer.pulled) == LABELS
    for label, arrays in consumer.pulled.items():
        assert_same_arrays(arrays, stored(harvested / f"{label}{SUFFIX}"))
        assert_same_arrays(stored(Path(manifest.output) / f"{label}{SUFFIX}"), arrays)
    with pytest.raises(ConfigError) as caught:
        build_reader(pulled, STREAM.batch_rows)
    assert str(caught.value) == (
        "dataset.source: the source is relative to an upstream target, known only in a run: build the reader from the "
        "section Resources.section returns there"
    )


@pytest.mark.parametrize(
    ("model", "path"), [(BundleWorkflow, "inputs.harvest"), (LoneWorkflow, "harvest")], ids=["bundle", "lone"]
)
def test_a_relative_source_is_checked_at_load(tmp_path: Path, model: type[Frozen], path: str) -> None:
    """The example loads, though its upstream target is known only in a run; a source that could lie outside any target
    does not."""
    config = tmp_path / "later.yaml"
    text = RELATIVE if model is BundleWorkflow else yaml.safe_dump(yaml.safe_load(RELATIVE)["inputs"])
    config.write_text(text, encoding="utf-8")
    load_config(model, config, [], [])
    for source in ("/elsewhere", "../beside"):
        with pytest.raises(ConfigError) as caught:
            load_config(model, config, [], [f"{path}.source={source}"])
        assert str(caught.value) == f"--set: {path}.source: {NOT_INSIDE} {source!r}"


def test_the_section_of_a_plain_resource_is_the_configured_one(tmp_path: Path, sources: Sources) -> None:
    """Of the streamed resource too, though its reader is served to no consumer."""
    inputs = within(sources.harvest)
    consumer = Holder()
    run_later(tmp_path / "out", inputs, None, consumer)
    for name, resource in inputs.items():
        assert consumer.resources.section(name) is resource
    with pytest.raises(ValueError) as caught:
        consumer.resources.section("absent")
    assert str(caught.value) == "no resource 'absent'; the task's resources: again, harvest"


def test_the_key_of_a_relative_source_is_pinned() -> None:
    """The bundle of the pins above, each source its resource's name, both read from upstream targets: relative, one of
    them relative, and neither, whose key holds no upstream task."""
    plain = {name: resource.model_copy(update={"source": name}) for name, resource in BUNDLE.items()}
    relative = {name: resource.model_copy(update={"relative_to_upstream": True}) for name, resource in plain.items()}
    links = Links((), {"gauges": G, "readings": U})
    assert bundle_key(relative, STREAM, U, {}, dict.fromkeys(BUNDLE, HARVEST)) == "0c0317401a6094ae"
    assert bundle_key(relative, STREAM, links, {}, {"gauges": YIELDS, "readings": HARVEST}) == "bc00920ebe43a8e6"
    one = plain | {"readings": relative["readings"]}
    assert bundle_key(one, STREAM, U, {}, {"readings": HARVEST}) == "f06c5a4a8f497cb5"
    assert bundle_key(plain, STREAM, U, {}) == "bac8838171e7fff3"
    assert bundle_key(plain, STREAM, links, {}) == "9933d2b91012643b"
