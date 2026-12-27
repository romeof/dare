"""The task logic, free of Luigi: Reading stores the input as the intermediate; Preprocessing cleans it; `produce` runs
a project's task over one dataset, and `run_task` one over named resources, whose `Consumer` writes the project's own
payload; `task_target` names the target a `run_task` call publishes, before it runs.

Every task streams batches from a producer (reader and contract) to a consumer (the rules and dare's writer, or the
project's consumer), save a pulled task, whose consumer reads its partitions through `Resources` and is streamed none,
and publishes its target all or nothing through one shared core, `build_target`: the target is named by its key, and its
manifest records the task, its sections, inputs, row counts, partitions, declared widenings and conversions, and, for a
task over resources, each resource, the upstream targets it names and the project's provenance its call names.
"""

from collections.abc import Callable, Collection, Generator, Iterable, Mapping, Sequence
from contextlib import ExitStack
from importlib.metadata import PackageNotFoundError
from pathlib import Path
from typing import Any, NamedTuple, Protocol, runtime_checkable

from dare.atomic import publish_directory, remove_directory, write_json
from dare.constants import (
    REPORT_FILE,
    RESOURCE_ACCESS,
    RESOURCE_CONVERTED,
    RESOURCE_INPUTS,
    RESOURCE_WIDENED,
    SECTION_DATASET,
    SECTION_INPUTS,
    SECTION_PREPROCESSING,
    SECTION_READING,
    SECTION_STREAM,
    TASK_NAME_REFUSED_CHARACTERS,
    TASK_NAMES_REFUSED,
    TASK_PREPROCESSING,
    TASK_READING,
)
from dare.contract import Batch, Partition
from dare.errors import ConfigError, Location, ProvenanceError, ReaderError, TargetError, attach
from dare.inputs import AccessMode, Bundle, Resource, Resources, bind_sources, build_resources, check_bundle
from dare.keys import InputStat, Links, bundle_key, stat_inputs, target_dir, task_key
from dare.provenance import (
    Manifest,
    Project,
    build_manifest,
    manifest_path,
    read_manifest,
    reused_manifest,
    start_clock,
    versions_of,
    write_manifest,
)
from dare.readers import Reader, build_reader
from dare.rules import RuleReport, RuleSet
from dare.schema import Column, DatasetSection, Frozen, PreprocessingSection, StreamSection
from dare.storage import PartitionIndex, check_schema, open_intermediate, write_intermediate
from dare.streaming import stream as stream_batches


def run_reading(
    dataset: DatasetSection, reading: StreamSection, target: Path, fingerprint: tuple[InputStat, ...]
) -> Manifest:
    """Read the dataset through its reader into the intermediate at `target` (named by its key). `fingerprint` is the
    input fingerprint the key was computed from (`keys.input_fingerprint`); an input that differs from it after the
    stream fails the build with a located error, and nothing is published."""

    def write(directory: Path, batches: Iterable[Batch], labels: tuple[Partition, ...]) -> int:
        return _store(directory, batches, dataset.columns, labels)

    return build_target(
        target,
        build_reader(dataset, reading.batch_rows),
        reading,
        write,
        task=TASK_READING,
        upstream_key=None,
        sections={SECTION_DATASET: dataset, SECTION_READING: reading},
        fingerprint=fingerprint,
    )


def run_preprocessing(
    reading_dir: Path, columns: tuple[Column, ...], section: PreprocessingSection, target: Path
) -> Manifest:
    """Apply the section's rules to Reading's output in `reading_dir`; write the cleaned intermediate, the report and
    the manifest to `target` (named by its key)."""
    check_schema(reading_dir, columns)
    reader = open_intermediate(reading_dir, columns, section.batch_rows)
    upstream = read_manifest(reading_dir)

    def write(directory: Path, batches: Iterable[Batch], labels: tuple[Partition, ...]) -> int:
        rules = RuleSet(section, columns, reader.source)
        report = RuleReport(rules)
        _store(directory, _cleaned(batches, rules, report), columns, labels)
        write_json(directory / REPORT_FILE, report.as_dict())
        return report.rows_out

    return build_target(
        target,
        reader,
        section,
        write,
        task=TASK_PREPROCESSING,
        upstream_key=upstream.key,
        sections={SECTION_PREPROCESSING: section},
    )


class Consumer(Protocol):
    """A project task's payload writer, driven by `produce` or `run_task` in the staging directory of the target.

    The directory is the target's temporary sibling, renamed to the target at publication, so a payload refers to its
    own files relative to it; `manifest.json` there is dare's. Every file the consumer opens there is closed before
    `finish` returns, best within the call that opened it: only a `FailureConsumer` is told of a failure, and Windows
    neither renames nor deletes a directory holding an open file. The optional calls `begin` (`ResourceConsumer`),
    `end_partition` (`PartitionConsumer`) and `abort` (`FailureConsumer`) reach every consumer with a method of that
    name, so the three names are reserved.

    No call changes the working directory while the outputs root or a source is relative, even for a moment, and none
    returns with it inside the staging directory: dare reads relative paths against it throughout the run, a
    prefetching stream in its own thread while the consumer's calls run, and Windows neither renames nor removes a
    directory a process works in. A source relative to its upstream target is none of these: it is bound to the
    target's absolute path at the call.
    """

    def consume(self, directory: Path, batch: Batch) -> None:
        """One validated batch, in stream order: rows of the partition `batch.partition` only, the partitions in
        `partitions()` order. A partition without rows arrives as no batch; the manifest lists every partition."""

    def finish(self, directory: Path) -> int:
        """Called once, after the last batch and before publication; returns the rows the payload holds, which the
        manifest records as `rows_out`."""


def produce(
    *,
    task: str,
    root: Path,
    dataset: DatasetSection,
    stream: StreamSection,
    sections: Mapping[str, Frozen],
    consumer: Consumer,
    upstream: Path | None = None,
) -> Manifest:
    """Run a project's task: the batches of the registered reader `dataset` names, validated against its contract and
    streamed as `stream` sets, drive `consumer`, and the payload it writes is published all or nothing at
    `<root>/<task>/<key>` with a manifest. Returns the manifest.

    The key hashes the dataset and stream sections, the project's `sections` by name and, without `upstream`, the
    fingerprint of the files the reader resolves, an input changed during the stream failing the build; with
    `upstream`, a target of an earlier task, that target's key instead, recorded as `upstream_key`, and every file the
    reader resolves must lie inside it (both resolved) for that key to cover what is read. An existing target returns
    its manifest, `output` naming where the target is now, without calling the consumer; the manifest a call returns
    is `built` when that call built the target. A raised exception publishes nothing and removes the staging directory
    (see `Consumer` for a file held open). A streamed partition the listing taken before the stream lacks, or one
    arriving after a partition listed later, is a `TargetError` before the consumer sees its batch. A
    `PartitionConsumer` and a `FailureConsumer` are told of partition ends and of a failure as under `run_task`;
    `begin` is `run_task`'s alone. No rule runs on this path, and the key, the rebuild switch, a project's provenance,
    several upstream targets and a source relative to its upstream target are `run_task`'s.

    A `Resource` given as `dataset` (its access mode and rules are applied by `run_task`), a `task` that is not one
    plain name, a section named `dataset` or `stream` (the manifest's own), or an upstream that does not hold every
    file read is a `ValueError`; a configuration error is a `ConfigError`.
    """
    if isinstance(dataset, Resource):
        raise ValueError(
            "a Resource is read by run_task, which applies its access mode and rules; produce reads a dataset"
        )
    _check_task_name(task)
    _check_sections(sections, {SECTION_DATASET, SECTION_STREAM})
    reader = build_reader(dataset, stream.batch_rows)
    fingerprint: tuple[InputStat, ...] | None = None
    upstream_key: str | None = None
    if upstream is None:
        fingerprint = stat_inputs(reader.resolve())
        key = task_key(dataset, stream, fingerprint, sections)
    else:
        upstream_key = read_manifest(upstream).key
        _require_inside(reader.resolve(), upstream)
        key = task_key(dataset, stream, upstream_key, sections)
    target = target_dir(root, task, key)
    if target.exists():
        return reused_manifest(target)

    def write(directory: Path, batches: Iterable[Batch], labels: tuple[Partition, ...]) -> int:
        return _consume(directory, batches, labels, consumer, None, None)

    return build_target(
        target,
        reader,
        stream,
        write,
        task=task,
        upstream_key=upstream_key,
        sections={SECTION_DATASET: dataset, SECTION_STREAM: stream, **sections},
        fingerprint=fingerprint,
    )


@runtime_checkable
class ResourceConsumer(Consumer, Protocol):
    """A project task's payload writer that reads the task's other resources, or pulls its driving one, driven by
    `run_task`."""

    def begin(self, directory: Path, resources: Resources) -> None:
        """Called once, in the staging directory, before the first batch, with the `Resources` object the consumer
        keeps for lookups and pulls during the stream and in `finish`."""


@runtime_checkable
class PartitionConsumer(Consumer, Protocol):
    """A project task's payload writer told where each partition ends, driven by `produce` or `run_task`."""

    def end_partition(self, directory: Path, label: Partition) -> None:
        """Called once per listed partition, in listing order, after its last batch and before the next partition's
        first: a partition without rows, or one the rules emptied, is ended with no batch before it. A pulled task ends
        none. When a stream fails, the rows the re-batcher still holds for a partition (`streaming.rebatch`) reach no
        consumer, nor does that partition's end."""


@runtime_checkable
class FailureConsumer(Consumer, Protocol):
    """A project task's payload writer told of a failure, driven by `produce` or `run_task`."""

    def abort(self, directory: Path, error: BaseException) -> None:
        """Called once with `error` when the run fails before `finish` returns (a reader, stream or rule error, dare's
        refusal of a streamed partition, a failing consumer call), in the staging directory, which still exists and is
        removed after; never after a `finish` that returned. An `Exception` it raises is logged and attached to `error`
        as a note, `error` propagating; an interrupt or exit it raises propagates in `error`'s place."""


def task_target(
    *,
    task: str,
    root: Path,
    inputs: Bundle,
    stream: StreamSection,
    sections: Mapping[str, Frozen],
    upstream: Path | Mapping[str, Path] | None = None,
) -> Path:
    """The target directory `run_task` with these arguments publishes, its key the last segment, without running it:
    the pre-build half of `run_task`, its checks, the resolution and the link included. A fingerprinted link stats the
    sources at this call, so the key holds while they are unchanged; a key exists once every file the task reads
    exists, so a task reading an upstream target has one once that target is published, and before raises what
    `run_task` would. The key hashes configuration and inputs, never code."""
    return _plan(task=task, root=root, inputs=inputs, stream=stream, sections=sections, upstream=upstream).target


def run_task(
    *,
    task: str,
    root: Path,
    inputs: Bundle,
    stream: StreamSection,
    sections: Mapping[str, Frozen],
    consumer: Consumer,
    upstream: Path | Mapping[str, Path] | None = None,
    rebuild: bool = False,
    code: Path | None = None,
    packages: Sequence[str] = (),
) -> Manifest:
    """Run a project's task over named resources: the batches of the one `stream` resource of `inputs`, validated
    against its contract, cleaned by its rules when it has them and streamed as `stream` sets, drive `consumer`, which
    reads every other resource by name through the `Resources` object a `ResourceConsumer` gets in `begin`; a task
    driven by a `random` resource streams nothing instead, its `ResourceConsumer` pulling that resource's partitions
    whole through `Resources`, in its own order. The payload it writes is published all or nothing at
    `<root>/<task>/<key>` with a manifest naming every resource and, with rules, `report.json` beside it. Returns the
    manifest, `built` when this call built the target.

    The key (`task_target`) hashes every resource's section by name, the stream section, the project's `sections` by
    name and the link: without `upstream`, the fingerprint of every file the resources' readers resolve, an input
    changed during the run failing the build; with `upstream` a target of an earlier task, that target's key, recorded
    as `upstream_key`, every file read lying inside it; with `upstream` a mapping of resource names to targets, each
    named target's key, recorded in `upstream_keys`, each named resource's files lying inside its own target, beside
    the fingerprint of the other resources' files, which the run checks as without upstream. The manifest records in
    `upstream_tasks` the task of each upstream target by the resource read from it, every resource under one target and
    each named resource under a mapping. Such a task enters the key only for a resource with `relative_to_upstream`,
    its `source` relative to its upstream target: the call binds the `source` to the target's absolute path, and the
    key hashes it as written beside the target's task, so a moved outputs root changes no key through it. Each reader
    reads inside its session (`Reader.session`; a lookup's retaining its files until the run ends), so its source is
    listed once and each file of a streamed or looked-up resource opened once, while a pulled resource, read in one
    pass, keeps one partition's files open at a time and reopens a file pulled again after another; the sessions end
    after `finish`, before the manifest is built. An existing target returns its manifest, `output` naming where the
    target is now, without calling the consumer; with `rebuild` it is removed first and built again, so a failed rebuild
    leaves no target. A raised exception publishes nothing and removes the staging directory, a `FailureConsumer` told
    first.

    `code` names a directory of the project's repository, resolved at the call, whose git commit and dirty flag the
    manifest records when the target is built, after the stream, beside dare's own; `packages` names distributions
    whose installed versions it records. Both are checked on every call, before any source is resolved: a `code` that
    is no directory, or a package not installed, is a `ProvenanceError`.

    A `task` that is not one plain name, a section named `stream` or like a resource, an upstream that does not hold
    every file read, an upstream mapping that is empty or names a resource the bundle lacks, or a `random` driver whose
    consumer is no `ResourceConsumer` is a `ValueError`; a configuration error, a bundle not driven by exactly one
    resource, streamed or pulled, among them, is a `ConfigError` at its path under `inputs`, as are, for a resource with
    `relative_to_upstream`, a missing upstream target, a `source` that is no relative path or holds a `..`, and a file
    outside the target.
    """
    if code is not None and not code.is_dir():
        raise ProvenanceError(f"{code}: no such directory, so the manifest could not record its repository")
    try:
        versions = versions_of(packages)
    except PackageNotFoundError as exc:
        raise ProvenanceError(f"package {exc.name!r} is not installed") from exc
    project = Project(None if code is None else code.resolve(), versions)
    planned = _plan(task=task, root=root, inputs=inputs, stream=stream, sections=sections, upstream=upstream)
    if inputs[planned.driver].access is AccessMode.RANDOM and not isinstance(consumer, ResourceConsumer):
        raise ValueError(
            f"resource {planned.driver!r} is pulled: its consumer, streamed nothing, must be a ResourceConsumer to "
            "pull it through the Resources object begin hands it"
        )
    if planned.target.exists():
        if not rebuild:
            return reused_manifest(planned.target)
        remove_directory(planned.target)
    readers, rules = planned.readers, planned.rules
    resources = Resources(planned.bound, readers)
    with ExitStack() as sessions:
        for name, reader in readers.items():
            sessions.enter_context(reader.session(retain=inputs[name].access is AccessMode.LOOKUP))

        def write(directory: Path, batches: Iterable[Batch], labels: tuple[Partition, ...]) -> int:
            cleaning = None if rules is None else (rules, RuleReport(rules, labels))
            rows = _consume(directory, batches, labels, consumer, resources, cleaning)
            sessions.close()  # before the manifest: no input is held at publication; a failing close publishes nothing
            return rows

        return build_target(
            planned.target,
            readers[planned.driver],
            stream,
            write,
            task=task,
            upstream_key=planned.upstream_key,
            sections={SECTION_STREAM: stream, **inputs, **sections},
            fingerprint=planned.fingerprint,
            resources={name: (inputs[name].access, reader) for name, reader in readers.items()},
            upstream_keys=planned.upstream_keys,
            project=project,
            upstream_tasks=planned.upstream_tasks,
        )


class _Planned(NamedTuple):
    """What a `run_task` call settles before it builds: the driving resource's name, every resource's section, bound to
    its upstream target, and reader, the stream's rules, the fingerprint the build checks the inputs against, the
    upstream key or keys and their tasks, and the target."""

    driver: str
    bound: dict[str, Resource]
    readers: dict[str, Reader]
    rules: RuleSet | None
    fingerprint: tuple[InputStat, ...] | None
    upstream_key: str | None
    upstream_keys: dict[str, str]
    upstream_tasks: dict[str, str]
    target: Path


def _plan(
    *,
    task: str,
    root: Path,
    inputs: Bundle,
    stream: StreamSection,
    sections: Mapping[str, Frozen],
    upstream: Path | Mapping[str, Path] | None,
) -> _Planned:
    """The pre-build half of `run_task` and all of `task_target`: the task name, the bundle, the sections and an
    upstream mapping checked, every resource bound to its upstream target, built and its files resolved, then the link
    and the key."""
    _check_task_name(task)
    driver = check_bundle(inputs, SECTION_INPUTS)
    _check_sections(sections, {SECTION_STREAM, *inputs})
    targets: Mapping[str, Path] = {}  # the upstream target each resource is read from, by its name
    if isinstance(upstream, Mapping):
        if not upstream:
            raise ValueError("an upstream mapping names at least one resource; a task without upstream passes None")
        unknown = sorted(upstream.keys() - inputs.keys())
        if unknown:
            names = ", ".join(sorted(inputs))
            raise ValueError(f"the upstream mapping names {unknown}, which the bundle lacks; its resources: {names}")
        targets = upstream
    elif upstream is not None:
        targets = dict.fromkeys(inputs, upstream)
    bound = bind_sources(inputs, targets, SECTION_INPUTS)
    readers, rules = build_resources(bound, stream.batch_rows, SECTION_INPUTS)
    files = {name: reader.resolve() for name, reader in readers.items()}
    # The dotted path of each source stated relative to its upstream target, by its resource's name.
    opting = {name: f"{SECTION_INPUTS}.{name}.source" for name in inputs if inputs[name].relative_to_upstream}
    fingerprint: tuple[InputStat, ...] | None = None
    upstream_key: str | None = None
    upstream_keys: dict[str, str] = {}
    upstream_tasks: dict[str, str] = {}
    link: tuple[InputStat, ...] | str | Links
    if upstream is None or isinstance(upstream, Mapping):
        for name in sorted(targets):
            manifest = read_manifest(targets[name])
            upstream_keys[name], upstream_tasks[name] = manifest.key, manifest.task
            _require_inside(files[name], targets[name], opting.get(name))
        fingerprint = stat_inputs(_fingerprinted(files, targets))
        link = fingerprint if upstream is None else Links(fingerprint, upstream_keys)
    else:
        manifest = read_manifest(upstream)
        upstream_key = manifest.key
        upstream_tasks = dict.fromkeys(sorted(inputs), manifest.task)  # every resource lies inside the one target
        for name in sorted(inputs):  # one by one, so a refusal names the source of the resource it is about
            _require_inside(_resolved_inputs({name: files[name]}), upstream, opting.get(name))
        link = upstream_key
    relative_to = {name: upstream_tasks[name] for name in opting}
    target = target_dir(root, task, bundle_key(inputs, stream, link, sections, relative_to))
    return _Planned(driver, bound, readers, rules, fingerprint, upstream_key, upstream_keys, upstream_tasks, target)


def build_target(
    target: Path,
    reader: Reader,
    settings: StreamSection,
    write_payload: Callable[[Path, Iterable[Batch], tuple[Partition, ...]], int],
    *,
    task: str,
    upstream_key: str | None,
    sections: Mapping[str, Frozen],
    fingerprint: tuple[InputStat, ...] | None = None,
    resources: Mapping[str, tuple[AccessMode, Reader]] | None = None,
    upstream_keys: Mapping[str, str] | None = None,
    project: Project | None = None,
    upstream_tasks: Mapping[str, str] | None = None,
) -> Manifest:
    """Publish `target` all or nothing: `reader`'s batches, streamed as `settings` sets, go to `write_payload(directory,
    batches, labels)`, which writes the payload into the staging directory and returns the rows it holds; then the
    manifest. The labels are listed once, here, before the stream starts, and the manifest records them. Outside a
    session the stream lists again in its own thread, where a cache would hide a source changed between the two
    listings: dare's own tasks and `produce` refuse a streamed partition the first listing lacks
    (`PartitionIndex.count`), and the fingerprint check fails a changed input; inside the reader's session (`run_task`)
    the stream takes the session's one listing. With `fingerprint`, an input that differs from it after the stream fails
    the build with a located error, and nothing is published.

    `resources` names every resource of a task over resources (`run_task`), `reader`, the driving one, among them: each
    reader is then resolved once after the stream, and that one result gives the manifest's inputs (every resource's
    files, a file several read entered once), each resource's entry and the fingerprint check's files, those of the
    resources `upstream_keys` names no upstream target for, so the manifest names no file that neither the check nor an
    upstream key covers. A task whose driving resource is pulled (`random`) opens no stream: `write_payload` gets no
    batch and no label (the consumer pulls through its `Resources`), and the manifest counts no row in. `upstream_keys`,
    `project` and `upstream_tasks` go to the manifest (`build_manifest`)."""
    labels = reader.partitions()
    pulled = resources is not None and any(mode is AccessMode.RANDOM for mode, _ in resources.values())

    def build(directory: Path) -> Manifest:
        started = start_clock()
        rows_in = 0

        def counted(batches: Iterable[Batch]) -> Generator[Batch, None, None]:
            nonlocal rows_in
            for batch in batches:
                rows_in += batch.rows
                yield batch

        if pulled:
            rows_out = write_payload(directory, (), ())
        else:
            with stream_batches(reader.batches(), settings.batch_rows, settings.prefetch_batches) as batches:
                rows_out = write_payload(directory, counted(batches), labels)
        described: dict[str, dict[str, Any]] | None = None
        if resources is None:
            inputs = checked = reader.resolve()
        else:
            resolved = {name: resource.resolve() for name, (_, resource) in resources.items()}
            inputs = _resolved_inputs(resolved)
            checked = _fingerprinted(resolved, upstream_keys or {})
            described = {}
            for name, (mode, resource) in resources.items():
                described[name] = {
                    RESOURCE_ACCESS: mode.value,
                    RESOURCE_INPUTS: [str(path.resolve()) for path in resolved[name]],
                    RESOURCE_WIDENED: sorted(resource.widened()),
                }
                converted = sorted(resource.converted())
                if converted:  # left out otherwise, so every other record keeps its fields
                    described[name][RESOURCE_CONVERTED] = converted
        manifest = build_manifest(
            task=task,
            key=target.name,
            upstream_key=upstream_key,
            output=target,
            sections=sections,
            inputs=inputs,
            rows_in=rows_in,
            rows_out=rows_out,
            started=started,
            partitions=labels,
            widened=sorted(reader.widened()),
            resources=described,
            upstream_keys=upstream_keys,
            project=project,
            upstream_tasks=upstream_tasks,
            converted=sorted(reader.converted()),
        )
        if fingerprint is not None:
            _check_unchanged(checked, fingerprint)
        write_manifest(directory, manifest)
        return manifest

    return publish_directory(target, build)


def _fingerprinted(files: Mapping[str, Sequence[Path]], named: Collection[str]) -> tuple[Path, ...]:
    """The resolved files (`_resolved_inputs`) of the resources `named` names no upstream target for: what a key's
    fingerprint covers, and what the build checks after the stream."""
    return _resolved_inputs({name: paths for name, paths in files.items() if name not in named})


def _store(
    directory: Path, batches: Iterable[Batch], columns: tuple[Column, ...], labels: tuple[Partition, ...]
) -> int:
    """`batches` written as the intermediate, the index of their partitions beside it when there are several; returns
    the rows written."""
    index = PartitionIndex(labels)
    rows = write_intermediate(index.count(batches), directory, columns)
    index.write(directory)
    return rows


def _check_task_name(task: str) -> None:
    if task in TASK_NAMES_REFUSED or any(character in task for character in TASK_NAME_REFUSED_CHARACTERS):
        raise ValueError(f"task {task!r} must be one plain name: it names a directory under the outputs root")


def _check_sections(sections: Mapping[str, Frozen], reserved: Collection[str]) -> None:
    """No project section takes a name the manifest's sections already hold."""
    taken = sorted(set(reserved) & sections.keys())
    if taken:
        raise ValueError(f"section name(s) {taken} are the manifest's own: name the project's sections otherwise")


def _require_inside(paths: Iterable[Path], upstream: Path, at: str | None = None) -> None:
    """Every file lies inside the upstream target (both resolved), so that target's key covers what is read; the first
    that does not is a `ValueError`, or a `ConfigError` at `at`, the dotted path of a source stated relative to that
    target."""
    inside = upstream.resolve()
    for path in paths:
        if not path.resolve().is_relative_to(inside):
            message = f"{path} lies outside the upstream target {upstream}, whose key would not cover it"
            raise ValueError(message) if at is None else ConfigError(at, message)


def _resolved_inputs(files: Mapping[str, Sequence[Path]]) -> tuple[Path, ...]:
    """Every resource's files resolved, resource by resource in sorted name order, each resource's in its own order; a
    file already given is skipped, so a file several resources read enters once."""
    resolved: dict[Path, None] = {}
    for name in sorted(files):
        for path in files[name]:
            resolved.setdefault(path.resolve(), None)
    return tuple(resolved)


def _consume(
    directory: Path,
    batches: Iterable[Batch],
    labels: tuple[Partition, ...],
    consumer: Consumer,
    resources: Resources | None,
    cleaning: tuple[RuleSet, RuleReport] | None,
) -> int:
    """A project task's payload, every consumer call made here: `begin` on a `ResourceConsumer` given `resources`
    (`run_task`'s); the streamed partitions checked against the listing (`PartitionIndex.count`) before any rule or
    consumer call, cleaned by the rules with `cleaning` (a batch they empty skipped, as a partition without rows arrives
    as no batch), each consumed, every listed partition's end told to a `PartitionConsumer` (`_announced`); then
    `finish`. A failure before `finish` returns is told to a `FailureConsumer` (`abort`) while the staging directory
    exists, then propagates. The manifest's file and, with rules, the report's are dare's and refused if the consumer
    wrote them; with rules, the report is written. Returns `finish`'s rows."""
    try:
        if resources is not None and isinstance(consumer, ResourceConsumer):
            consumer.begin(directory, resources)
        checked = PartitionIndex(labels).count(batches)
        if cleaning is not None:
            checked = (batch for batch in _cleaned(checked, *cleaning) if batch.rows)
        if isinstance(consumer, PartitionConsumer):
            checked = _announced(checked, labels, consumer, directory)
        for batch in checked:
            consumer.consume(directory, batch)
        rows = consumer.finish(directory)
    except BaseException as exc:
        if isinstance(consumer, FailureConsumer):
            try:
                consumer.abort(directory, exc)
            except Exception as failure:  # abort's own failure must not hide the run's: logged and noted on it
                attach(failure, exc, "the consumer's abort failed")
        raise
    _refuse_written(manifest_path(directory), "manifest")
    if cleaning is not None:
        _refuse_written(directory / REPORT_FILE, "report")
        write_json(directory / REPORT_FILE, cleaning[1].as_dict())
    return rows


def _announced(
    batches: Iterable[Batch], labels: tuple[Partition, ...], consumer: PartitionConsumer, directory: Path
) -> Generator[Batch, None, None]:
    """`batches` passed through, every listed partition ended in listing order: before a batch of a later partition,
    each partition before it; after the last batch, the rest. `PartitionIndex.count` has already refused a partition
    out of listing order, so one pointer walks the labels."""
    ended = 0
    for batch in batches:
        while labels[ended] != batch.partition:
            consumer.end_partition(directory, labels[ended])
            ended += 1
        yield batch
    for label in labels[ended:]:
        consumer.end_partition(directory, label)


def _refuse_written(path: Path, what: str) -> None:
    if path.exists():
        raise TargetError(f"{path}: the consumer wrote the {what}'s file, which is dare's")


def _check_unchanged(inputs: Iterable[Path], fingerprint: tuple[InputStat, ...]) -> None:
    """Every input as the key's fingerprint records it: a file added or removed since, or a size or modification time
    that differs, is a located `ReaderError` naming the file."""
    before = {stat.path: stat for stat in fingerprint}
    after = {stat.path: stat for stat in stat_inputs(inputs)}
    for path in sorted(before.keys() | after.keys()):
        if before.get(path) != after.get(path):
            raise ReaderError(
                Location(path, 0, 0),
                f"the input changed during the run: {_stat_text(before.get(path))} -> {_stat_text(after.get(path))}",
            )


def _stat_text(stat: InputStat | None) -> str:
    return "absent" if stat is None else f"size {stat.size}, mtime_ns {stat.mtime_ns}"


def _cleaned(batches: Iterable[Batch], rules: RuleSet, report: RuleReport) -> Generator[Batch, None, None]:
    offset = 0
    for batch in batches:
        cleaned, counts = rules.apply(batch, offset)
        report.add(counts)
        offset += batch.rows
        yield cleaned
