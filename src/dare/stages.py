"""The task logic, free of Luigi: Reading stores the input as the intermediate; Preprocessing cleans it; `produce` runs
a project's task, whose `Consumer` writes the project's own payload.

Every task streams batches from a producer (reader and contract) to a consumer (the rules and dare's writer, or the
project's consumer) and publishes its target all or nothing through one shared core, `build_target`: the target is named
by its key, and its manifest records the task, its sections, inputs, row counts, partitions and declared widenings.
"""

from collections.abc import Callable, Generator, Iterable, Mapping
from pathlib import Path
from typing import Protocol

from dare.atomic import publish_directory, write_json
from dare.constants import (
    REPORT_FILE,
    SECTION_DATASET,
    SECTION_PREPROCESSING,
    SECTION_READING,
    SECTION_STREAM,
    TASK_NAME_REFUSED_CHARACTERS,
    TASK_NAMES_REFUSED,
    TASK_PREPROCESSING,
    TASK_READING,
)
from dare.contract import Batch, Partition
from dare.errors import Location, ReaderError, TargetError
from dare.keys import InputStat, stat_inputs, target_dir, task_key
from dare.provenance import Manifest, build_manifest, manifest_path, read_manifest, start_clock, write_manifest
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
        rules = RuleSet(section, columns)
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
    """A project task's payload writer, driven by `produce` in the staging directory of the target.

    The directory is the target's temporary sibling, renamed to the target at publication, so a payload refers to its
    own files relative to it; `manifest.json` there is dare's. Every file the consumer opens there is closed before
    `finish` returns, best within the call that opened it: it is told of no failure, and Windows neither renames nor
    deletes a directory holding an open file.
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
    its manifest without calling the consumer. A raised exception publishes nothing and removes the staging directory
    (see `Consumer` for a file held open). A streamed partition the listing taken before the stream lacks, or one
    arriving after a partition listed later, is a `TargetError` before the consumer sees its batch. No rule runs on
    this path.

    A `task` that is not one plain name, a section named `dataset` or `stream` (the manifest's own), or an upstream
    that does not hold every file read is a `ValueError`; a configuration error is a `ConfigError`.
    """
    if task in TASK_NAMES_REFUSED or any(character in task for character in TASK_NAME_REFUSED_CHARACTERS):
        raise ValueError(f"task {task!r} must be one plain name: it names a directory under the outputs root")
    reserved = sorted({SECTION_DATASET, SECTION_STREAM} & sections.keys())
    if reserved:
        raise ValueError(f"section name(s) {reserved} are the manifest's own: name the project's sections otherwise")
    reader = build_reader(dataset, stream.batch_rows)
    fingerprint: tuple[InputStat, ...] | None = None
    upstream_key: str | None = None
    if upstream is None:
        fingerprint = stat_inputs(reader.resolve())
        key = task_key(dataset, stream, fingerprint, sections)
    else:
        upstream_key = read_manifest(upstream).key
        inside = upstream.resolve()
        for path in reader.resolve():
            if not path.resolve().is_relative_to(inside):
                raise ValueError(f"{path} lies outside the upstream target {upstream}, whose key would not cover it")
        key = task_key(dataset, stream, upstream_key, sections)
    target = target_dir(root, task, key)
    if target.exists():
        return read_manifest(target)

    def write(directory: Path, batches: Iterable[Batch], labels: tuple[Partition, ...]) -> int:
        for batch in PartitionIndex(labels).count(batches):
            consumer.consume(directory, batch)
        rows = consumer.finish(directory)
        if manifest_path(directory).exists():
            raise TargetError(f"{manifest_path(directory)}: the consumer wrote the manifest's file, which is dare's")
        return rows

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
) -> Manifest:
    """Publish `target` all or nothing: `reader`'s batches, streamed as `settings` sets, go to `write_payload(directory,
    batches, labels)`, which writes the payload into the staging directory and returns the rows it holds; then the
    manifest. The labels are listed once, here, before the stream starts, and the manifest records them; the stream
    lists again in its own thread, where a cache would hide a source changed between the two listings: dare's own tasks
    and `produce` refuse a streamed partition the first listing lacks (`PartitionIndex.count`), and the fingerprint
    check fails a changed input. With `fingerprint`, an input that differs from it after the stream fails the build with
    a located error, and nothing is published."""
    labels = reader.partitions()

    def build(directory: Path) -> Manifest:
        started = start_clock()
        rows_in = 0

        def counted(batches: Iterable[Batch]) -> Generator[Batch, None, None]:
            nonlocal rows_in
            for batch in batches:
                rows_in += batch.rows
                yield batch

        with stream_batches(reader.batches(), settings.batch_rows, settings.prefetch_batches) as batches:
            rows_out = write_payload(directory, counted(batches), labels)
        inputs = reader.resolve()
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
        )
        if fingerprint is not None:
            _check_unchanged(inputs, fingerprint)
        write_manifest(directory, manifest)
        return manifest

    return publish_directory(target, build)


def _store(
    directory: Path, batches: Iterable[Batch], columns: tuple[Column, ...], labels: tuple[Partition, ...]
) -> int:
    """`batches` written as the intermediate, the index of their partitions beside it when there are several; returns
    the rows written."""
    index = PartitionIndex(labels)
    rows = write_intermediate(index.count(batches), directory, columns)
    index.write(directory)
    return rows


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
