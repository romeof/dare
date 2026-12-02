"""Write the canonical synthetic dataset in every example format.

    python scripts/generate.py --out data/example [--scale 1] [--formats hdf5 root ...] [--seed 20261129]

The dataset is a multi-sensor time series: per base block of 2,000 rows, 500 one-second timestamps x 4 sensors, with
values drawn inside the preprocessing bounds and defects injected at fixed rows (`VALUE_DEFECTS`, `TIME_DEFECTS`). At
scale k the block repeats k times, each repetition 500 s later than the previous, so every rule's expected count is k
times its base count. Data is built and written in chunks of `CHUNK_BLOCKS` blocks, so memory stays bounded at any
scale, and a Parquet output of more chunks than one part file holds is a directory of part files under the same name.
Every file is written under its final name inside a temporary directory, then, once all are complete, moved into place
file by file; any run removes an existing `SHA256SUMS` before moving its files; only a full scale-1 run writes a new
one, last. One generator run per `--out`: the temporary directory has a fixed name under it.
"""

import argparse
import csv
import hashlib
import json
import logging
import operator
import os
import sys
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import ExitStack
from pathlib import Path
from typing import Any

import h5py
import numpy as np
import numpy.lib.format
import pyarrow as pa
import pyarrow.parquet as pq
import uproot
from numpy.typing import NDArray

from dare import logconfig, storage
from dare.atomic import remove_directory, temp_directory
from dare.constants import TEMP_SUFFIX
from dare.schema import LoggingSection

type Arrays = Mapping[str, NDArray[Any]]
type Dtypes = Mapping[str, np.dtype[Any]]
type Writer = Callable[[Path, Dtypes, int, Iterable[Arrays]], None]

logger = logging.getLogger(Path(__file__).stem)

SEED = 20261129
BLOCK_ROWS = 2000
SENSORS = 4
BLOCK_SHIFT_S = 500  # one block spans 500 timestamps; block b starts b x 500 s after block 0
EPOCH_NS = 1_767_225_600 * 10**9  # 2026-01-01T00:00:00Z
SECOND_NS = 10**9
CHUNK_BLOCKS = 32  # 64,000 rows per chunk: every stored unit stays below one 65,536-row batch
CHUNK_ROWS = CHUNK_BLOCKS * BLOCK_ROWS
TEMP_NAME = f"{TEMP_SUFFIX}generate"
SUMS_FILE = "SHA256SUMS"
GROUP = "sensors"
TREE = "sensors"

COLUMNS: dict[str, np.dtype[Any]] = {
    "time_ns": np.dtype(np.int64),
    "sensor_id": np.dtype(np.int32),
    "temperature": np.dtype(np.float32),
    "pressure": np.dtype(np.float32),
    "humidity": np.dtype(np.float32),
}
VALUE_RANGES = {"temperature": (15.0, 30.0), "pressure": (980.0, 1040.0), "humidity": (30.0, 70.0)}

# Defects at fixed rows of every block; row r holds timestamp r // 4 of sensor r % 4. None overlaps another.
VALUE_DEFECTS = (
    ("temperature", (100, 101, 102), float("nan")),  # missing.temperature drops them
    ("pressure", (300, 301), float("nan")),  # missing.pressure fills them
    ("humidity", (500,), float("nan")),  # missing.humidity keeps it
    ("temperature", (700, 701), 120.0),  # range.temperature drops them
    ("pressure", (900,), 2000.0),  # range.pressure drops it
)
TIME_DEFECTS = (
    (1100, 274),  # sensor 0, timestamp 275 set to 274, row 1096's: ordering duplicate
    (1301, 320),  # sensor 1, timestamp 325 set to 320, below its maximum 324 (row 1297): ordering out of order
)

FILES = {
    "hdf5": "sensors.h5",
    "root": "sensors.root",
    "parquet": "sensors.parquet",
    "arrow": "sensors.arrow",
    "csv": "sensors.csv",
    "jsonl": "sensors.jsonl",
    "npy": "sensors_npy",
}
FORMATS = tuple(FILES)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Write the synthetic example dataset in the example formats.")
    parser.add_argument("--out", type=Path, required=True, help="output directory, used as given")
    parser.add_argument("--scale", type=int, default=1, help="number of 2,000-row blocks (default 1)")
    parser.add_argument("--formats", nargs="+", choices=FORMATS, default=list(FORMATS), help="default: all")
    parser.add_argument("--seed", type=int, default=SEED, help=f"random seed (default {SEED})")
    args = parser.parse_args(argv)
    if args.scale < 1:
        parser.error("--scale must be at least 1")
    logconfig.setup(LoggingSection())
    generate(args.out, args.scale, args.formats, args.seed)
    logger.info("wrote %d rows in %s to %s", args.scale * BLOCK_ROWS, ", ".join(args.formats), args.out)
    return 0


def generate(out: Path, scale: int, formats: Sequence[str], seed: int = SEED) -> None:
    """Write the dataset at `scale` in `formats` into `out`: written in a temporary folder first, then moved into place
    file by file; any run removes an existing `SHA256SUMS` before its moves, and only a full scale-1 run writes a new
    one, last."""
    with temp_directory(out / TEMP_NAME) as temp:
        for name in formats:
            WRITERS[name](temp / FILES[name], COLUMNS, scale * BLOCK_ROWS, chunks(scale, seed))
        sums = out / SUMS_FILE
        if sums.is_file():
            sums.unlink()
            logger.info("removed %s: only a full scale-1 run writes it anew, last", SUMS_FILE)
        for name in formats:
            _move(temp / FILES[name], out / FILES[name])
        if scale == 1 and set(formats) == set(FORMATS):
            _write_sums(temp / SUMS_FILE, out)
            os.replace(temp / SUMS_FILE, sums)


def dataset(scale: int = 1, seed: int = SEED) -> dict[str, NDArray[Any]]:
    """The whole dataset in memory, as every format stores it."""
    parts = list(chunks(scale, seed))
    return {name: np.concatenate([part[name] for part in parts]) for name in COLUMNS}


def chunks(scale: int, seed: int) -> Iterator[dict[str, NDArray[Any]]]:
    """The dataset in chunks of at most `CHUNK_BLOCKS` blocks."""
    rng = np.random.default_rng(seed)
    for first in range(0, scale, CHUNK_BLOCKS):
        yield _chunk(rng, first, min(CHUNK_BLOCKS, scale - first))


def _chunk(rng: np.random.Generator, first_block: int, blocks: int) -> dict[str, NDArray[Any]]:
    row = np.tile(np.arange(BLOCK_ROWS, dtype=np.int64), blocks)
    shift = (first_block + np.arange(blocks, dtype=np.int64)) * BLOCK_SHIFT_S
    chunk: dict[str, NDArray[Any]] = {
        "time_ns": EPOCH_NS + (row // SENSORS + np.repeat(shift, BLOCK_ROWS)) * SECOND_NS,
        "sensor_id": (row % SENSORS).astype(np.int32),
    }
    for name, (low, high) in VALUE_RANGES.items():
        chunk[name] = rng.uniform(low, high, row.size).astype(np.float32)
    starts = np.arange(blocks) * BLOCK_ROWS
    for name, offsets, value in VALUE_DEFECTS:
        for offset in offsets:
            chunk[name][starts + offset] = value
    for offset, timestamp in TIME_DEFECTS:
        chunk["time_ns"][starts + offset] = EPOCH_NS + (timestamp + shift) * SECOND_NS
    return chunk


def write_hdf5(path: Path, dtypes: Dtypes, rows: int, chunks: Iterable[Arrays]) -> None:
    """One chunked, compressed dataset per column under group `sensors`; dataset times are not recorded."""
    with h5py.File(path, "w") as file:
        group = file.create_group(GROUP)
        datasets = {name: _hdf5_dataset(group, name, dtype, rows) for name, dtype in dtypes.items()}
        start = 0
        for chunk in chunks:
            size = _rows(chunk)
            for name, data in datasets.items():
                data[start : start + size] = chunk[name]
            start += size


def _hdf5_dataset(group: Any, name: str, dtype: np.dtype[Any], rows: int) -> Any:
    if rows == 0:  # a chunk dimension must be positive: an empty dataset is stored unchunked and uncompressed
        return group.create_dataset(name, shape=(0,), dtype=dtype, track_times=False)
    chunk_shape = (min(CHUNK_ROWS, rows),)
    return group.create_dataset(
        name, shape=(rows,), dtype=dtype, chunks=chunk_shape, compression="gzip", track_times=False
    )


def write_root(path: Path, dtypes: Dtypes, rows: int, chunks: Iterable[Arrays]) -> None:
    """A TTree `sensors`, one branch per column, one basket per chunk."""
    with uproot.recreate(path) as file:
        file.mktree(TREE, dict(dtypes))
        for chunk in chunks:
            file[TREE].extend({name: chunk[name] for name in dtypes})


def write_parquet(path: Path, dtypes: Dtypes, rows: int, chunks: Iterable[Arrays]) -> None:
    """Compressed as the intermediate, one row group per chunk. More chunks than one part file holds are written as a
    directory of part files under the same name, as the intermediate is, so a reader's footer stays bounded."""
    schema = _arrow_schema(dtypes)
    batches = (_record_batch(chunk, schema) for chunk in chunks)
    if rows > storage.PART_ROW_GROUPS * CHUNK_ROWS:
        storage.write_parts(batches, path, schema)
        return
    with pq.ParquetWriter(path, schema, compression=storage.COMPRESSION) as writer:
        for batch in batches:
            if batch.num_rows:
                writer.write_batch(batch, row_group_size=batch.num_rows)


def write_arrow(path: Path, dtypes: Dtypes, rows: int, chunks: Iterable[Arrays]) -> None:
    """An Arrow IPC file, one record batch per chunk."""
    schema = _arrow_schema(dtypes)
    with pa.OSFile(str(path), "wb") as sink, pa.ipc.new_file(sink, schema) as writer:
        for chunk in chunks:
            writer.write_batch(_record_batch(chunk, schema))


def write_csv(path: Path, dtypes: Dtypes, rows: int, chunks: Iterable[Arrays]) -> None:
    """A header row, then one line per row: shortest float text, `NaN` for a missing value, `True`/`False`."""
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file, lineterminator="\n")
        writer.writerow(dtypes)
        for chunk in chunks:
            writer.writerows(zip(*(_text(chunk[name], "NaN", ("True", "False")) for name in dtypes), strict=True))


def write_jsonl(path: Path, dtypes: Dtypes, rows: int, chunks: Iterable[Arrays]) -> None:
    """One JSON object per line: shortest float text, `null` for a missing value, `true`/`false`."""
    keys = [f"{json.dumps(name)}: " for name in dtypes]
    with path.open("w", newline="", encoding="utf-8") as file:
        for chunk in chunks:
            columns = [_text(chunk[name], "null", ("true", "false")) for name in dtypes]
            file.writelines(
                "{" + ", ".join(map(operator.add, keys, values)) + "}\n" for values in zip(*columns, strict=True)
            )


def write_npy(path: Path, dtypes: Dtypes, rows: int, chunks: Iterable[Arrays]) -> None:
    """A directory of `<column>.npy` files: each header declares all rows, then the chunks are appended."""
    path.mkdir()
    with ExitStack() as stack:
        files = {}
        for name, dtype in dtypes.items():
            file = stack.enter_context((path / f"{name}.npy").open("wb"))
            header = {"descr": numpy.lib.format.dtype_to_descr(dtype), "fortran_order": False, "shape": (rows,)}
            numpy.lib.format.write_array_header_1_0(file, header)
            files[name] = file
        for chunk in chunks:
            for name, file in files.items():
                np.ascontiguousarray(chunk[name]).tofile(file)


WRITERS: dict[str, Writer] = {
    "hdf5": write_hdf5,
    "root": write_root,
    "parquet": write_parquet,
    "arrow": write_arrow,
    "csv": write_csv,
    "jsonl": write_jsonl,
    "npy": write_npy,
}


def _rows(chunk: Arrays) -> int:
    return len(next(iter(chunk.values())))


def _arrow_schema(dtypes: Dtypes) -> pa.Schema:
    return pa.schema([(name, pa.from_numpy_dtype(dtype)) for name, dtype in dtypes.items()])


def _record_batch(chunk: Arrays, schema: pa.Schema) -> pa.RecordBatch:
    return pa.record_batch([chunk[name] for name in schema.names], schema=schema)


def _text(array: NDArray[Any], missing: str, true_false: tuple[str, str]) -> NDArray[np.str_]:
    """Values as text: a float's shortest text that parses back to the same value of its own dtype."""
    if array.dtype == np.bool_:
        return np.where(array, *true_false)
    text = array.astype(str)
    if array.dtype.kind == "f":
        text[np.isnan(array)] = missing
    return text


def _move(source: Path, target: Path) -> None:
    """Move a complete file or directory into place. Neither a directory nor a file that a directory replaces can be
    replaced in one step, so such a target is removed first, a directory all or nothing."""
    if target.is_dir():
        remove_directory(target)
    elif source.is_dir() and target.exists():
        target.unlink()
    os.replace(source, target)


def _write_sums(path: Path, out: Path) -> None:
    """`sha256sum` lines for every example file (each member of the NPY directory), with POSIX relative paths."""
    files = [member for name in FORMATS for member in _members(out / FILES[name])]
    entries = sorted((file.relative_to(out).as_posix(), _sha256(file)) for file in files)
    path.write_text("".join(f"{digest}  {name}\n" for name, digest in entries), encoding="utf-8", newline="\n")


def _members(path: Path) -> list[Path]:
    return sorted(path.iterdir()) if path.is_dir() else [path]


def _sha256(path: Path) -> str:
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


if __name__ == "__main__":
    sys.exit(main())
