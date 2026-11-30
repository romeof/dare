"""The task logic, free of Luigi: Reading stores the input as the intermediate; Preprocessing cleans it.

Each stage streams batches from a producer (reader and contract) to a consumer (rules and writer) and publishes its
output directory all or nothing.
"""

from collections.abc import Generator, Iterable
from pathlib import Path

from dare.atomic import publish_directory, write_json
from dare.constants import (
    REPORT_FILE,
    SECTION_DATASET,
    SECTION_PREPROCESSING,
    SECTION_READING,
    TASK_PREPROCESSING,
    TASK_READING,
)
from dare.contract import Batch
from dare.provenance import Manifest, build_manifest, read_manifest, start_clock, write_manifest
from dare.readers import build_reader
from dare.rules import RuleReport, RuleSet
from dare.schema import Column, DatasetSection, PreprocessingSection, StreamSection
from dare.storage import check_schema, open_intermediate, write_intermediate
from dare.streaming import stream


def run_reading(dataset: DatasetSection, reading: StreamSection, target: Path) -> Manifest:
    """Read the dataset through its reader into the intermediate at `target` (named by its key)."""
    reader = build_reader(dataset, reading.batch_rows)

    def build(directory: Path) -> Manifest:
        started = start_clock()
        with stream(reader.batches(), reading.batch_rows, reading.prefetch_batches) as batches:
            rows = write_intermediate(batches, directory, dataset.columns)
        manifest = build_manifest(
            task=TASK_READING,
            key=target.name,
            upstream_key=None,
            output=target,
            sections={SECTION_DATASET: dataset, SECTION_READING: reading},
            inputs=reader.resolve(),
            rows_in=rows,
            rows_out=rows,
            started=started,
        )
        write_manifest(directory, manifest)
        return manifest

    return publish_directory(target, build)


def run_preprocessing(
    reading_dir: Path, columns: tuple[Column, ...], section: PreprocessingSection, target: Path
) -> Manifest:
    """Apply the section's rules to Reading's output in `reading_dir`; write the cleaned intermediate, the report and
    the manifest to `target` (named by its key)."""
    check_schema(reading_dir, columns)
    reader = open_intermediate(reading_dir, columns, section.batch_rows)
    upstream = read_manifest(reading_dir)

    def build(directory: Path) -> Manifest:
        started = start_clock()
        rules = RuleSet(section, columns)
        report = RuleReport(rules)
        with stream(reader.batches(), section.batch_rows, section.prefetch_batches) as batches:
            write_intermediate(_cleaned(batches, rules, report), directory, columns)
        write_json(directory / REPORT_FILE, report.as_dict())
        manifest = build_manifest(
            task=TASK_PREPROCESSING,
            key=target.name,
            upstream_key=upstream.key,
            output=target,
            sections={SECTION_PREPROCESSING: section},
            inputs=reader.resolve(),
            rows_in=report.rows_in,
            rows_out=report.rows_out,
            started=started,
        )
        write_manifest(directory, manifest)
        return manifest

    return publish_directory(target, build)


def _cleaned(batches: Iterable[Batch], rules: RuleSet, report: RuleReport) -> Generator[Batch, None, None]:
    offset = 0
    for batch in batches:
        cleaned, counts = rules.apply(batch, offset)
        report.add(counts)
        offset += batch.rows
        yield cleaned
