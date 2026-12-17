"""Inspect the input data or the outputs of a workflow.

    python dev/scripts/describe.py --config configs/workflow.yaml --overlay configs/formats/hdf5.yaml [--rows 5]
        [--no-count]
    python dev/scripts/describe.py --config configs/workflow.yaml --overlay configs/formats/hdf5.yaml --outputs
        [--rows 5] [--no-count]

Without `--outputs`: the data contract with units, the files the configured reader resolves, the first rows and the
row count streamed through the reader. With `--outputs`: the Preprocessing report of the run this configuration
describes and the first rows of its output; a run not executed yet, an output folder without its report, or a
`report.json` that is not a JSON object is an error naming the path. `--no-count` shows the first rows only: no row
count, and the input past the reader's stored units read for those rows is not checked against the contract.
"""

import argparse
import json
import sys
from collections.abc import Generator, Sequence
from pathlib import Path

from dare import cli, keys, storage
from dare.atomic import read_json_object
from dare.constants import REPORT_FILE, TASK_PREPROCESSING
from dare.contract import Batch
from dare.errors import TargetError
from dare.readers import build_reader
from dare.schema import StreamSection, Workflow
from dare.streaming import stream


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Inspect the input data or the outputs of a workflow.")
    cli.add_arguments(parser)
    parser.add_argument("--rows", type=int, default=5, help="rows to show (default 5)")
    parser.add_argument("--outputs", action="store_true", help="inspect the run's outputs instead of its input")
    parser.add_argument(
        "--no-count",
        action="store_true",
        help="show the first rows only: no row count, and no contract check of the input past the reader's stored "
        "units read for those rows",
    )
    args = parser.parse_args(argv)
    with cli.exit_on_error():
        workflow = cli.start(args)
        count = not args.no_count
        lines = (
            describe_outputs(workflow, args.rows, count) if args.outputs else describe_input(workflow, args.rows, count)
        )
        sys.stdout.write("\n".join(lines) + "\n")
        return 0


def describe_input(workflow: Workflow, rows: int, count: bool) -> list[str]:
    reader = build_reader(workflow.dataset, workflow.reading.batch_rows)
    lines = ["Contract (name, dtype, role, nullable, unit):"]
    for column in workflow.dataset.columns:
        nullable = "nullable" if column.nullable else "required"
        lines.append(f"  {column.name:<14}{column.dtype:<9}{column.role:<7}{nullable:<10}{column.unit or '-'}")
    lines.append(f"Files read by the {workflow.dataset.reader} reader:")
    lines.extend(f"  {path}" for path in reader.resolve())
    return lines + _head_and_count(reader.batches(), workflow.reading, rows, count)


def describe_outputs(workflow: Workflow, rows: int, count: bool) -> list[str]:
    reading_key = keys.reading_key(
        workflow.dataset, workflow.reading, keys.input_fingerprint(workflow.dataset, workflow.reading)
    )
    key = keys.preprocessing_key(reading_key, workflow.preprocessing)
    directory = keys.target_dir(Path(workflow.outputs.root), TASK_PREPROCESSING, key)
    if not directory.is_dir():
        raise TargetError(f"no output at {directory}: run pipeline.py with this configuration first")
    report_file = directory / REPORT_FILE
    if not report_file.is_file():
        raise TargetError(f"no report at {report_file}: the folder is not a Preprocessing output")
    report = read_json_object(report_file)
    lines = [f"Preprocessing output: {directory}", "Report:"]
    lines.extend(f"  {name}: {json.dumps(value, sort_keys=True)}" for name, value in sorted(report.items()))
    reader = storage.open_intermediate(directory, workflow.dataset.columns, workflow.preprocessing.batch_rows)
    return lines + _head_and_count(reader.batches(), workflow.preprocessing, rows, count)


def _head_and_count(batches: Generator[Batch, None, None], section: StreamSection, rows: int, count: bool) -> list[str]:
    """The first `rows` rows as an aligned table, then, when `count` is set, the row count of the whole stream; without
    it the stream runs in the calling thread, whatever `section.prefetch_batches`, and stops once the head is complete:
    a producer would check as much input past the head as it read before the stop, an amount thread timing decides."""
    head: list[Batch] = []
    total = 0
    with stream(batches, section.batch_rows, section.prefetch_batches if count else 0) as streamed:
        for batch in streamed:
            if total < rows:
                head.append(batch.select(slice(0, rows - total)))
            total += batch.rows
            if not count and total >= rows:
                break
    lines = [f"First {sum(part.rows for part in head)} rows:", *_table(head)]
    if count:
        lines.append(f"Rows: {total}")
    return lines


def _table(parts: list[Batch]) -> list[str]:
    """The rows as right-aligned text columns under a header of column names."""
    if not parts:
        return []
    columns = [[name, *(str(value) for part in parts for value in part[name])] for name in parts[0]]
    widths = [max(map(len, column)) for column in columns]
    return [
        "  " + "  ".join(cell.rjust(width) for cell, width in zip(row, widths, strict=True))
        for row in zip(*columns, strict=True)
    ]


if __name__ == "__main__":
    sys.exit(main())
