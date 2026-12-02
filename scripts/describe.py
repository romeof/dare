"""Inspect the input data or the outputs of a workflow.

    python scripts/describe.py --config configs/workflow.yaml --overlay configs/formats/hdf5.yaml [--rows 5]
    python scripts/describe.py --config configs/workflow.yaml --overlay configs/formats/hdf5.yaml --outputs

Without `--outputs`: the data contract with units, the files the configured reader resolves, the first rows and the
row count streamed through the reader. With `--outputs`: the Preprocessing report of the run this configuration
describes and the first rows of its output; a run not executed yet, or an output folder without its report, is an error
naming the missing path.
"""

import argparse
import json
import sys
from collections.abc import Generator, Sequence
from pathlib import Path

from dare import cli, keys, storage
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
    args = parser.parse_args(argv)
    with cli.exit_on_error():
        workflow = cli.start(args)
        lines = describe_outputs(workflow, args.rows) if args.outputs else describe_input(workflow, args.rows)
        sys.stdout.write("\n".join(lines) + "\n")
        return 0


def describe_input(workflow: Workflow, rows: int) -> list[str]:
    reader = build_reader(workflow.dataset, workflow.reading.batch_rows)
    lines = ["Contract (name, dtype, role, nullable, unit):"]
    for column in workflow.dataset.columns:
        nullable = "nullable" if column.nullable else "required"
        lines.append(f"  {column.name:<14}{column.dtype:<9}{column.role:<7}{nullable:<10}{column.unit or '-'}")
    lines.append(f"Files read by the {workflow.dataset.reader} reader:")
    lines.extend(f"  {path}" for path in reader.resolve())
    return lines + _head_and_count(reader.batches(), workflow.reading, rows)


def describe_outputs(workflow: Workflow, rows: int) -> list[str]:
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
    report = json.loads(report_file.read_text(encoding="utf-8"))
    lines = [f"Preprocessing output: {directory}", "Report:"]
    lines.extend(f"  {name}: {json.dumps(value, sort_keys=True)}" for name, value in sorted(report.items()))
    reader = storage.open_intermediate(directory, workflow.dataset.columns, workflow.preprocessing.batch_rows)
    return lines + _head_and_count(reader.batches(), workflow.preprocessing, rows)


def _head_and_count(batches: Generator[Batch, None, None], section: StreamSection, rows: int) -> list[str]:
    """The first `rows` rows as an aligned table, then the row count of the whole stream."""
    head: list[Batch] = []
    total = 0
    with stream(batches, section.batch_rows, section.prefetch_batches) as streamed:
        for batch in streamed:
            if total < rows:
                head.append(batch.select(slice(0, rows - total)))
            total += batch.rows
    return [f"First {sum(part.rows for part in head)} rows:", *_table(head), f"Rows: {total}"]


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
