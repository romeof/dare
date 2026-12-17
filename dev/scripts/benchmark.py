"""Measure wall time and peak memory per reader and per task on scaled copies of the example dataset.

    python dev/scripts/benchmark.py --data <directory> --scales 100 1000 10000 [--formats ...] [--prefetch 0 2]
        [--batch-rows N]

For each scale the parent generates the inputs under `--data` (the task input, HDF5, always), then runs every cell in
a fresh child process (this script with `--measure`), which reports its wall time, its rows and its own peak resident
memory as one JSON line: the peak only grows within a process, so one process per cell is the only exact method. A
cell without a result within `CELL_TIMEOUT_S` is stopped, and the run ends naming it.
Reader cells stream a format through the tasks' own composition (re-batcher, then prefetcher) into a sink that reads
every value once, as a task would, and counts the rows; task cells run Reading on the HDF5 input and Preprocessing on
one Reading output. Every cell's rows are checked against the dataset's known counts. Before the timed cells of an
input, one untimed read warms the file cache, and the prefetch order alternates between inputs. `--batch-rows` sets
both stages' batch size in every cell: a small one multiplies the batches, so a term growing per batch shows cheaply.
The Markdown tables go to standard output. One benchmark run per `--data` directory: the inputs and the task targets
reuse fixed names under it.
"""

import argparse
import json
import logging
import shutil
import subprocess
import sys
import time
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

import generate
import numpy as np

from dare import logconfig
from dare.config import load_workflow
from dare.contract import Batch
from dare.keys import input_fingerprint
from dare.readers import build_reader
from dare.schema import LoggingSection, Workflow
from dare.stages import run_preprocessing, run_reading
from dare.storage import DATA_DIR, INTERMEDIATE_READER
from dare.streaming import stream

logger = logging.getLogger(Path(__file__).stem)

CONFIGS = Path(__file__).resolve().parents[2] / "configs"
TASK_INPUT = "hdf5"
MEMORY_MAPPED = ("arrow", "npy")  # readers with a memory_map option, also measured with it on
MEMORY_MAP = ("memory_map=true",)
KINDS = ("reader", "reading", "preprocessing")
STREAM_SECTIONS = ("reading", "preprocessing")
KEPT_PER_BLOCK = 1992  # rows of a block that survive the shipped rules: the oracle of dev/tests/test_pipeline.py
ROW_BYTES = sum(dtype.itemsize for dtype in generate.COLUMNS.values())  # decoded bytes per row
TIE = 0.05  # prefetch 2 must be at least 5 % faster than 0 to be the default
MIB = 1 << 20
CELL_TIMEOUT_S = 3600  # above the slowest documented cell (622.8 s, docs/performance.md), with room for slower machines


@dataclass(frozen=True)
class Cell:
    kind: str
    name: str
    scale: int
    prefetch: int
    rows: int
    wall_s: float
    peak_rss_mib: float


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Measure wall time and peak memory per reader and per task.")
    parser.add_argument("--data", type=Path, help="directory for the generated inputs and the task outputs (required)")
    parser.add_argument(
        "--scales", type=int, nargs="+", default=[1], help="dataset scales, in 2,000-row blocks (default 1)"
    )
    parser.add_argument("--formats", nargs="+", choices=generate.FORMATS, default=list(generate.FORMATS))
    parser.add_argument(
        "--prefetch", type=int, nargs="+", default=[0, 2], help="prefetch depths to compare (default 0 2)"
    )
    parser.add_argument("--batch-rows", type=int, help="rows per batch of both stages (default: the workflow's)")
    parser.add_argument("--measure", choices=KINDS, help=argparse.SUPPRESS)
    parser.add_argument("--format", choices=generate.FORMATS, help=argparse.SUPPRESS)
    parser.add_argument("--input", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--depth", type=int, help=argparse.SUPPRESS)
    parser.add_argument("--target", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--option", action="append", default=[], help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    if args.measure:
        return measure(args.measure, args.format, args.input, args.depth, args.target, args.option, args.batch_rows)
    if args.data is None:
        parser.error("--data is required")
    if args.batch_rows is not None and args.batch_rows < 1:
        parser.error("--batch-rows must be at least 1")
    logconfig.setup(LoggingSection())
    cells = run(args.data, sorted(args.scales), args.formats, args.prefetch, args.batch_rows)
    sys.stdout.write(render(cells))
    return 0


def run(
    data: Path, scales: list[int], formats: Sequence[str], depths: Sequence[int], batch_rows: int | None
) -> list[Cell]:
    """Every cell at every scale: each format's reader (Arrow IPC and NPY also memory-mapped), then Reading on the task
    input, then Preprocessing on the output of the first Reading cell. The prefetch order alternates between cells."""
    cells: list[Cell] = []
    for scale in scales:
        directory = data / f"scale-{scale}"
        inputs = sorted({*formats, TASK_INPUT})
        logger.info("scale %d: generating %s", scale, ", ".join(inputs))
        generate.generate(directory, scale, inputs)
        for index, fmt in enumerate(formats):
            source = directory / generate.FILES[fmt]
            cells += _cells("reader", fmt, fmt, source, source, scale, _order(depths, index), None, batch_rows)
            if fmt in MEMORY_MAPPED:
                order = _order(depths, index + 1)
                name = f"{fmt} (memory map)"
                cells += _cells("reader", name, fmt, source, source, scale, order, None, batch_rows, MEMORY_MAP)
        task_input = directory / generate.FILES[TASK_INPUT]
        order = _order(depths, len(formats))
        cells += _cells("reading", "Reading", TASK_INPUT, task_input, task_input, scale, order, directory, batch_rows)
        reading_dir = directory / f"reading-{order[0]}"
        intermediate, order = reading_dir / DATA_DIR, _order(depths, len(formats) + 1)
        cells += _cells(
            "preprocessing",
            "Preprocessing",
            INTERMEDIATE_READER,
            intermediate,
            reading_dir,
            scale,
            order,
            directory,
            batch_rows,
        )
    return cells


def _cells(
    kind: str,
    name: str,
    fmt: str,
    warm: Path,
    source: Path,
    scale: int,
    depths: Sequence[int],
    directory: Path | None,
    batch_rows: int | None,
    options: Sequence[str] = (),
) -> list[Cell]:
    """One untimed read of `warm` through the `fmt` reader, then one timed child per prefetch depth, with the reader
    `options` (`key=value`); a task cell writes a fresh `<kind>-<depth>` target under `directory`. A cell whose rows
    differ from the dataset's known count ends the run."""
    _child("reader", fmt, warm, depths[0], None, options, batch_rows)
    cells = []
    for depth in depths:
        target = None if directory is None else directory / f"{kind}-{depth}"
        if target is not None and target.exists():
            shutil.rmtree(target)
        result = _child(kind, fmt, source, depth, target, options, batch_rows)
        rows = int(result["rows"])
        expected = scale * (KEPT_PER_BLOCK if kind == "preprocessing" else generate.BLOCK_ROWS)
        if rows != expected:
            raise SystemExit(f"{kind} {name}, scale {scale}, prefetch {depth}: {rows} rows, expected {expected}")
        cell = Cell(
            kind="reader" if kind == "reader" else "task",
            name=name,
            scale=scale,
            prefetch=depth,
            rows=rows,
            wall_s=result["wall_s"],
            peak_rss_mib=result["peak_rss_mib"],
        )
        logger.info(
            "%s %s, scale %d, prefetch %d: %.3f s, %.1f MiB", kind, name, scale, depth, cell.wall_s, cell.peak_rss_mib
        )
        cells.append(cell)
    return cells


def _order(depths: Sequence[int], index: int) -> list[int]:
    """The prefetch depths, reversed for every other input, so file-cache state cannot favour one depth."""
    return list(depths) if index % 2 == 0 else list(reversed(depths))


def _child(
    kind: str, fmt: str, source: Path, depth: int, target: Path | None, options: Sequence[str], batch_rows: int | None
) -> dict[str, float]:
    command = [sys.executable, __file__, "--measure", kind, "--format", fmt, "--input", str(source)]
    command += ["--depth", str(depth)] + ([] if target is None else ["--target", str(target)])
    command += [argument for option in options for argument in ("--option", option)]
    command += [] if batch_rows is None else ["--batch-rows", str(batch_rows)]
    try:
        completed = subprocess.run(command, check=True, capture_output=True, text=True, timeout=CELL_TIMEOUT_S)
    except subprocess.CalledProcessError as exc:
        exc.add_note(f"the cell's standard error:\n{exc.stderr}")
        raise
    except subprocess.TimeoutExpired as exc:
        raise SystemExit(
            f"{kind} {fmt} {source}, prefetch {depth}: no result within {CELL_TIMEOUT_S} s; the cell was stopped"
        ) from exc
    result: dict[str, float] = json.loads(completed.stdout)
    return result


def measure(
    kind: str,
    fmt: str,
    source: Path,
    depth: int,
    target: Path | None,
    options: Sequence[str],
    batch_rows: int | None,
) -> int:
    """One cell, in this process: its wall time, rows and peak resident memory as one JSON line on stdout."""
    workflow = _workflow(fmt, source, depth, options, batch_rows)
    started = time.perf_counter()
    if kind == "reader":
        reader = build_reader(workflow.dataset, workflow.reading.batch_rows)
        with stream(reader.batches(), workflow.reading.batch_rows, depth) as batches:
            rows = sum(_read_values(batch) for batch in batches)
    elif kind == "reading":
        rows = run_reading(
            workflow.dataset, workflow.reading, _required(target), input_fingerprint(workflow.dataset, workflow.reading)
        ).rows_out
    else:
        rows = run_preprocessing(source, workflow.dataset.columns, workflow.preprocessing, _required(target)).rows_out
    wall_s = time.perf_counter() - started
    sys.stdout.write(json.dumps({"rows": rows, "wall_s": wall_s, "peak_rss_mib": peak_rss_mib()}) + "\n")
    return 0


def _read_values(batch: Batch) -> int:
    """Read every byte of the batch once, as any consumer would, and return its rows: a memory-mapped unit that nobody
    reads is never paged in, which would make a mapped reader look free."""
    for array in batch.values():
        array.view(np.uint8).sum(dtype=np.uint64)
    return batch.rows


def _workflow(fmt: str, source: Path, depth: int, options: Sequence[str], batch_rows: int | None) -> Workflow:
    sets = [f"dataset.source={json.dumps(str(source))}", *(f"dataset.options.{option}" for option in options)]
    sets += [f"{section}.prefetch_batches={depth}" for section in STREAM_SECTIONS]
    sets += [] if batch_rows is None else [f"{section}.batch_rows={batch_rows}" for section in STREAM_SECTIONS]
    return load_workflow(CONFIGS / "workflow.yaml", [CONFIGS / "formats" / f"{fmt}.yaml"], sets)


def _required(target: Path | None) -> Path:
    if target is None:
        raise SystemExit("--target is required for a task cell")
    return target


def peak_rss_mib() -> float:
    """This process's peak resident memory: PeakWorkingSetSize on Windows, VmHWM on Linux (the post-exec address
    space only; getrusage would fold in the peak of the process the exec replaced)."""
    if sys.platform == "win32":
        import ctypes
        from ctypes import wintypes

        class Counters(ctypes.Structure):
            _fields_ = [
                ("cb", wintypes.DWORD),
                ("PageFaultCount", wintypes.DWORD),
                ("PeakWorkingSetSize", ctypes.c_size_t),
                ("WorkingSetSize", ctypes.c_size_t),
                ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                ("PagefileUsage", ctypes.c_size_t),
                ("PeakPagefileUsage", ctypes.c_size_t),
            ]

        counters = Counters()
        counters.cb = ctypes.sizeof(counters)
        process = ctypes.windll.kernel32.GetCurrentProcess
        process.restype = wintypes.HANDLE
        query = ctypes.windll.psapi.GetProcessMemoryInfo
        query.argtypes = [wintypes.HANDLE, ctypes.POINTER(Counters), wintypes.DWORD]
        if not query(process(), ctypes.byref(counters), counters.cb):
            raise ctypes.WinError()
        return float(counters.PeakWorkingSetSize) / MIB
    if sys.platform == "linux":
        for line in Path("/proc/self/status").read_text(encoding="ascii").splitlines():
            if line.startswith("VmHWM:"):
                return int(line.split()[1]) * 1024 / MIB
        raise SystemExit("VmHWM missing from /proc/self/status")
    raise SystemExit(f"peak memory is measured on Windows and Linux only, not {sys.platform}")


def render(cells: list[Cell]) -> str:
    """The cells table, then per reader and task its memory growth and the faster prefetch at the largest scale."""
    lines = [
        "| Kind | Name | Scale | Rows | Prefetch | Wall (s) | Million rows/s | Peak RSS (MiB) |",
        "|---|---|---:|---:|---:|---:|---:|---:|",
    ]
    for cell in cells:
        rate = cell.rows / cell.wall_s / 1e6 if cell.wall_s else float("inf")
        lines.append(
            f"| {cell.kind} | {cell.name} | {cell.scale} | {cell.rows} | {cell.prefetch} | {cell.wall_s:.3f} "
            f"| {rate:.2f} | {cell.peak_rss_mib:.1f} |"
        )
    smallest, largest = min(cell.scale for cell in cells), max(cell.scale for cell in cells)
    lines += [
        "",
        f"| Kind | Name | Prefetch | Peak RSS at scale {smallest} (MiB) | at scale {largest} (MiB) | Growth | "
        f"Wall at scale {largest} (s) |",
        "|---|---|---:|---:|---:|---:|---:|",
    ]
    by_key = {(cell.kind, cell.name, cell.prefetch, cell.scale): cell for cell in cells}
    names = list(dict.fromkeys((cell.kind, cell.name) for cell in cells))
    depths = sorted({cell.prefetch for cell in cells})
    for kind, name in names:
        for depth in depths:
            low, high = by_key[(kind, name, depth, smallest)], by_key[(kind, name, depth, largest)]
            growth = (high.peak_rss_mib - low.peak_rss_mib) / low.peak_rss_mib * 100
            lines.append(
                f"| {kind} | {name} | {depth} | {low.peak_rss_mib:.1f} | {high.peak_rss_mib:.1f} | {growth:+.1f} % "
                f"| {high.wall_s:.3f} |"
            )
    peak = max(cell.peak_rss_mib for cell in cells if cell.scale == smallest)
    decoded = largest * generate.BLOCK_ROWS * ROW_BYTES / MIB
    lines += [
        "",
        f"Largest scale decodes to {decoded:.1f} MiB = {decoded / peak:.2f} x the largest peak RSS at scale {smallest} "
        f"({peak:.1f} MiB); rows span {largest // smallest}x.",
    ]
    if len(depths) > 1:
        lines.append(f"Faster prefetch at scale {largest} (a lead under {TIE:.0%} is a tie, which keeps the lowest):")
        for kind, name in names:
            walls = {depth: by_key[(kind, name, depth, largest)].wall_s for depth in depths}
            timings = ", ".join(f"{depth}: {wall:.3f} s" for depth, wall in walls.items())
            lines.append(f"- {kind} {name}: {faster(walls)} ({timings})")
    return "\n".join(lines) + "\n"


def faster(walls: dict[int, float]) -> int:
    """The prefetch default: the lowest depth, unless another is at least `TIE` faster; then the fastest of those."""
    lowest = min(walls)
    leads = [depth for depth, wall in walls.items() if wall < walls[lowest] * (1 - TIE)]
    return min(leads, key=walls.__getitem__) if leads else lowest


if __name__ == "__main__":
    sys.exit(main())
