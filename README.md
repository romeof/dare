# DARE: Data Analysis Reference Environment

A small data pipeline built with care, in Python: it reads any input format through one reader contract, cleans the
data with configurable rules, and shows the practices that keep such a pipeline correct, robust and efficient.

- **Robust.** Every batch is checked against a declared data contract. Every data error names its source, batch, rows
  and column. Every output is published all or nothing. A failure in a background thread reaches the caller as the
  original exception.
- **Efficient.** Data streams in fixed-size batches and is stored in part files of bounded size, so peak memory stays
  flat as the input grows: in the published run, the largest rise from 200,000 to 20 million rows among the default
  readers and the tasks at their shipped settings was 9.1 % ([performance](#performance), which also names the one
  input layout that still grows). Outputs are content-addressed: an identical rerun computes nothing, and a changed
  rule reruns only the step it affects.
- **Format-agnostic.** HDF5, ROOT, Parquet, Arrow IPC, CSV, JSON Lines and NPY are the initial readers, not the limits:
  a new format is one module, one import line and its test.
- **Reproducible.** Seeded example data with checksums, one lock file for Windows and Linux, and a manifest beside
  every output.

## What and why

DARE runs two steps, **Reading** and **Preprocessing**, as a [Luigi](https://github.com/spotify/luigi) DAG:

```
input (any registered format) -> Reading -> intermediate -> Preprocessing -> cleaned data + report
```

Reading turns the input into a stream of NumPy batches and stores it; Preprocessing drops or fills missing values,
enforces value ranges and removes duplicated or out-of-order records per key, and reports exactly what each rule did.
Nothing follows Preprocessing: DARE is a reference for the part every analysis needs first, reading heterogeneous data
correctly and cleaning it reproducibly, without assuming what the analysis will be.

It is meant to be read: every design decision has a short record of why and what it costs (`docs/adr/`), and every
practice in the [Coding Philosophy](#coding-philosophy) table points to the file that applies it.

## Architecture

| Part | Role |
|---|---|
| Luigi | Orchestration: `Preprocessing.requires()` returns `Reading`; a task whose output exists is skipped. Only `src/dare/tasks.py` imports it. |
| `pipeline.py` | Entry point: loads and validates the configuration, builds the DAG, removes outputs on `--force`, runs Luigi, prints one summary line per task, exits 1 on any failure. |
| Workflow definitions | `configs/workflow.yaml` (the data contract, the rules, batch sizes, logging), one overlay per example format in `configs/formats/`, and `--set dotted.key=value` overrides. |
| Package code | `src/dare/`: the reader layer, the contract, streaming, rules, storage, keys, provenance and the task logic (`src/dare/stages.py`), importable and tested without Luigi. |
| Schemas | The data contract (`dataset.columns`: name, dtype, role, nullable, unit) and one model per configuration section, in `src/dare/schema.py`. |
| Pydantic | Validates the configuration into frozen, typed models; unknown keys and cross-field contradictions fail before any task runs, naming the file and dotted path. |
| Config | `src/dare/config.py` merges the base, the overlays and `--set` in order and records which source supplied each value, so every error names its origin. |
| Readers | One module per format under `src/dare/readers/`, registered by name; the base class converts and validates every unit, so no reader can skip the contract. |
| Producer/consumer | Each stage streams batches from a producer (reader and contract) to a consumer (rules and writer); with `prefetch_batches > 0` the producer runs in its own thread, a bounded number of batches ahead (`src/dare/streaming.py`). |
| Tests | `tests/`: one module per boundary, from configuration errors to the end-to-end oracle; see [Testing](#testing). |

More detail, with a diagram and the module map: [`docs/architecture.md`](docs/architecture.md).

### Design decisions

| Decision | Why | Trade-off |
|---|---|---|
| Common representation: a batch of 1-D NumPy columns ([ADR 0001](docs/adr/0001-common-representation.md)) | Every library can produce it, and every rule vectorizes on it directly. | NumPy has no native nulls: only float columns are nullable (NaN), and v1 holds numeric and bool columns only. |
| Data contract declared in configuration, checked at the boundary ([ADR 0002](docs/adr/0002-data-contract.md)) | A wrong dtype, a missing column or a forbidden NaN fails where it enters, with a located message, never inside a rule. | One NaN scan per non-nullable float column; a dataset whose dtypes vary between files must be converted first. |
| One reader contract, readers registered by name ([ADR 0003](docs/adr/0003-reader-contract-and-registry.md)) | A new format needs no change to the workflow, the contract or the rules; the core never branches on a format. | The configuration names its reader explicitly instead of guessing from a file suffix. |
| Luigi DAG with content-addressed targets ([ADR 0004](docs/adr/0004-content-addressed-targets.md)) | An identical rerun computes nothing, a changed rule reruns only Preprocessing, and a changed input never reuses a stale output. | Old outputs accumulate until removed; moving the checkout or touching the input recomputes, even with unchanged bytes. |
| Measured streaming ([ADR 0005](docs/adr/0005-measured-streaming.md)) | Fixed-size batches and part files of bounded size keep memory flat for inputs larger than RAM; the producer thread and memory maps are used only where measured to help. | A per-batch overhead; small text-parser blocks cost some speed on large text files; a single Parquet input file's footer still grows with its row groups. |
| Three rule families, output independent of the batch size ([ADR 0007](docs/adr/0007-preprocessing-rules.md)) | Missing-value, range and ordering rules vectorize on boolean masks and give the same result for any batch size. | No rule needing global statistics (outliers); the ordering rule loops over the keys present in each batch. |

## Input architecture

A reader receives an opaque `source` string, its own options, the contract columns and the batch size. It answers two
questions: which files does the source name (`_find`), and what are its stored units (`_iter_raw`). The base class
`Reader` (`src/dare/readers/base.py`) does everything else, in methods a reader cannot override: it sorts the files and
reports a missing source; it converts each unit, validates it against the contract and numbers it, so every error
carries `source=… batch=k rows=a-b column=c`; and it wraps the exception classes the reader's library raises on a
corrupt or foreign file (`LIBRARY_ERRORS`), keeping the original as the cause. Nothing in the contract assumes a file
suffix, a single file, hierarchical keys, tree branches or a flat table: the NPY reader reads a directory of files, the
Parquet reader a file or a directory of part files, the HDF5 reader a group of datasets, the ROOT reader the branches
of a tree.

### Add a format

A new format is one reader module, its one import line, and its test. The worked example in this repository is
[`tests/test_plugin.py`](tests/test_plugin.py): a reader for a run-length text format that exists only in that test,
registered there and run through `pipeline.py`. The walkthrough below adds a reader for
[logfmt](https://brandur.org/logfmt), lines of `key=value` pairs.

1. Create `src/dare/readers/logfmt.py`. `SingleFileReader` supplies `_find` for a one-file source; `LIBRARY_ERRORS`
   lists the exceptions a malformed file raises; `require_columns` runs before the first unit; and each yielded unit
   owns its memory (never a buffer refilled after the yield, since prefetched units wait in a queue):

   ```python
   """logfmt reader: one record per line, `key=value` pairs separated by spaces."""

   from collections.abc import Generator
   from typing import Any

   import numpy as np
   from numpy.typing import NDArray

   from dare.readers.base import SingleFileReader, require_columns
   from dare.readers.registry import register_reader


   @register_reader
   class LogfmtReader(SingleFileReader):
       name = "logfmt"
       LIBRARY_ERRORS = (ValueError,)  # a pair without "=" or a value that does not parse

       def _iter_raw(self) -> Generator[dict[str, NDArray[Any]], None, None]:
           with self._file().open(encoding="utf-8") as file:
               records: list[dict[str, str]] = []
               for number, line in enumerate(file):
                   records.append(dict(pair.split("=", 1) for pair in line.split()))
                   if number == 0:  # no header: the first record names the columns, checked once
                       require_columns(records[0], self.columns, self.location)
                   if len(records) == self.batch_rows:
                       yield self._unit(records)
                       records = []
               if records:
                   yield self._unit(records)

       def _unit(self, records: list[dict[str, str]]) -> dict[str, NDArray[Any]]:
           arrays = {}
           for column in self.columns:
               texts = [record.get(column.name, "nan") for record in records]
               parse = np.float64 if column.numpy_dtype.kind == "f" else column.numpy_dtype
               arrays[column.name] = np.array(texts, dtype=parse).astype(column.numpy_dtype)
           return arrays
   ```

2. Register it: add one line to `src/dare/readers/__init__.py`:

   ```python
   from dare.readers import logfmt as logfmt
   ```

3. Test it: create `tests/test_logfmt.py`, which writes the example dataset as logfmt and runs it through the whole
   pipeline:

   ```python
   """The logfmt reader reads the example dataset and runs through the pipeline."""

   import json
   from pathlib import Path

   import generate

   import pipeline

   CONFIGS = Path(__file__).resolve().parents[1] / "configs"


   def test_logfmt_through_the_pipeline(tmp_path: Path) -> None:
       data = generate.dataset()
       texts = {name: array.astype(str) for name, array in data.items()}
       rows = len(data["time_ns"])
       source = tmp_path / "sensors.logfmt"
       lines = (" ".join(f"{name}={texts[name][row]}" for name in data) for row in range(rows))
       source.write_text("\n".join(lines) + "\n", encoding="utf-8")
       overlay = tmp_path / "logfmt.yaml"
       overlay.write_text(json.dumps({"dataset": {"reader": "logfmt", "source": source.as_posix()}}))
       out = (tmp_path / "out").as_posix()
       args = ["--config", str(CONFIGS / "workflow.yaml"), "--overlay", str(overlay), "--set", f"outputs.root={out}"]
       assert pipeline.main(args) == 0
       (report,) = (tmp_path / "out" / "preprocessing").glob("*/report.json")
       assert json.loads(report.read_text())["rows_out"] == 1992
   ```

4. Run it, then the whole suite:

   ```
   uv run pytest tests/test_logfmt.py -q
   uv run pytest -q
   ```

The workflow, the data contract and Preprocessing are unchanged: `pipeline.py` reads the new format through its
registered name. A production reader would hand parsing to a library rather than loop over lines in Python.

## Formats

These are the initial readers of a format-agnostic framework: each example file holds the same synthetic dataset, and
every reader yields the same common representation.

| Format | Example file | Reader | Common representation |
|---|---|---|---|
| HDF5 | `data/example/sensors.h5` | `hdf5` (`src/dare/readers/hdf5.py`): one dataset per column under group `sensors`, read in whole chunks | `Batch`: 1-D NumPy arrays, `time_ns` int64, `sensor_id` int32, `temperature`, `pressure`, `humidity` float32 |
| ROOT | `data/example/sensors.root` | `root` (`src/dare/readers/root.py`): the branches of TTree `sensors`, through uproot as NumPy arrays | the same `Batch` |
| Parquet | `data/example/sensors.parquet` | `parquet` (`src/dare/readers/parquet.py`): a file or a directory of part files, one row group at a time, projected | the same `Batch`, converted from Arrow without a copy when null-free |
| Arrow IPC | `data/example/sensors.arrow` | `arrow` (`src/dare/readers/arrow.py`): the stored record batches, projected at read time | the same `Batch`, converted from Arrow without a copy when null-free |
| CSV | `data/example/sensors.csv` | `csv` (`src/dare/readers/delimited.py`): parsed straight into the contract's types | the same `Batch` |
| JSON Lines | `data/example/sensors.jsonl` | `jsonl` (`src/dare/readers/jsonl.py`): parsed against the contract's schema | the same `Batch` |
| NPY directory | `data/example/sensors_npy/` | `npy` (`src/dare/readers/npy.py`): one `<column>.npy` file per column, read in lockstep | the same `Batch` |

### Why these seven

| Format | Structure exercised | Why it is useful |
|---|---|---|
| HDF5 | hierarchical: a group of datasets | scientific arrays and simulation output |
| ROOT | tree: TTree branches stored in baskets | high-energy physics and event data |
| Parquet | columnar on disk, row groups | the standard for analytics data at rest |
| Arrow IPC | columnar in memory, record batches | zero-copy interchange between tools and processes |
| CSV | row text, positional, typed only by the contract | the universal export format |
| JSON Lines | semi-structured row text, keys per row | logs, event streams and machine-learning datasets |
| NPY directory | one array per column: a multi-file layout | training data stored as arrays, memory-mappable |

Together they span hierarchical, tree, columnar (on disk and in memory), row-text, semi-structured and multi-file
layouts, so the reader contract is exercised rather than repeated.

## Coding Philosophy

Useful patterns applied with judgment, not dogma: each practice below earns its place by what it prevents, and each has
a cost.

| Aspect | Practice | Why it can help | Trade-off | Where in the code |
|---|---|---|---|---|
| Correctness | Check every batch against a declared contract at the reader boundary | A wrong dtype or a missing column fails where it enters, not inside a rule | One NaN scan per non-nullable float column | `src/dare/contract.py` |
| Correctness | Typed, frozen configuration; unknown keys refused; cross-field checks with dotted paths | A typo or contradiction fails before any work, naming the file and key | Every key must be declared in a model | `src/dare/schema.py`, `src/dare/config.py` |
| Correctness | Exact equivalence tests across formats (values and dtypes, NaN equal to NaN) | Proves every reader yields the same data, bit for bit | The committed example must be regenerated whenever the generator changes | `tests/test_equivalence.py` |
| Correctness | A hand-derived oracle for the end-to-end result | The expected counts come from the defect positions, not from running the code | Must be re-derived when the dataset or the rules change | `tests/test_pipeline.py` |
| Robustness | All-or-nothing outputs: build in a temporary sibling, publish with one `os.replace` | A crash never leaves a partial output that looks complete | An existing output must be removed first (`--force`) | `src/dare/atomic.py` |
| Robustness | Located errors; a reader's library errors wrapped with their cause | Every failure names source, batch, rows and column | Each reader lists its library's exception classes, checked by tests | `src/dare/readers/base.py` |
| Robustness | A producer thread that delivers its exceptions and stops with the consumer | A background failure is never lost, and no thread outlives the stream | More code than a plain loop; a bounded join can time out (reported, never hidden) | `src/dare/streaming.py` |
| Robustness | Fail fast: configuration, reader name and options validated before any task | No partial run on a bad configuration | Startup does all checks even when only one task will run | `src/dare/config.py`, `pipeline.py` |
| Reproducibility | Content-addressed outputs with a manifest | Valid outputs are reused; every output records what produced it | Old outputs accumulate | `src/dare/keys.py`, `src/dare/provenance.py` |
| Reproducibility | Seeded generator, `SHA256SUMS`, one lock file | Anyone can regenerate and verify the example and the environment | Compressed bytes differ between platforms, so regeneration is compared by value | `scripts/generate.py`, `uv.lock` |
| Efficiency | Stream fixed-size batches; cut every reader's units to one batch size | Flat memory for inputs larger than RAM; outputs independent of the format | Per-batch overhead | `src/dare/streaming.py` |
| Efficiency | Vectorized rules on boolean masks; loops over keys, never rows | NumPy speed without a compiler | The ordering rule loops over the keys present in each batch | `src/dare/rules.py` |
| Efficiency | Measure before optimizing: one process per benchmark cell, defaults set from numbers | The prefetch thread and memory maps are used only where they help | The benchmark must be rerun when the code changes | `scripts/benchmark.py`, `docs/performance.md` |
| Architecture | Orchestration apart from processing: only the task module imports Luigi | The logic is tested without Luigi, and Luigi could be replaced | One more layer between the tasks and their logic | `src/dare/tasks.py`, `src/dare/stages.py` |
| Architecture | One reader contract and a registry; no format branch in the workflow | A new format is a module, an import line and a test | The configuration names its reader | `src/dare/readers/registry.py`, `tests/test_boundaries.py` |
| Simplicity | Named constants, strict typing, lint and formatting in the checks | Mistakes surface before the code runs | Annotations everywhere; untyped libraries need scoped settings | `src/dare/constants.py`, `pyproject.toml` |
| Observability | Standard-library logging, text or JSON; Luigi at WARNING; one summary line per task | No logging dependency; machine-readable when needed | No structured fields beyond the message | `src/dare/logconfig.py`, `pipeline.py` |

## Reproducibility

- **Seeded data.** `scripts/generate.py` writes the example dataset from seed 20261129, in chunks, in every format;
  `data/example/SHA256SUMS` lists the committed files, and the tests check them and compare a regeneration by value.
- **Locked environment.** `uv.lock` pins every package for Windows and Linux; `.python-version` selects Python 3.13
  (3.12 is supported, [ADR 0006](docs/adr/0006-python-pin.md)).
- **Content-addressed outputs.** Each task writes `outputs/<task>/<key>/`, where the key hashes the configuration that
  matters and the input fingerprint ([ADR 0004](docs/adr/0004-content-addressed-targets.md)).
- **Provenance.** `manifest.json` beside every output: configuration sections and hashes, inputs with sha256, the git
  commit and dirty flag, Python and package versions, row counts and timings.
- **Determinism.** In one locked environment, reruns produce byte-identical `data.parquet` parts and `report.json`
  (`tests/test_stages.py`); `manifest.json` holds timestamps and is excluded.

The reuse demo: run the pipeline twice, then rerun with a tighter temperature range. The second run skips both tasks;
the third skips Reading, whose input and settings did not change, and reruns Preprocessing:

```
INFO pipeline: Reading ran: 0.120 s, 2000 -> 2000 rows, outputs\reading\…
INFO pipeline: Preprocessing ran: 0.101 s, 2000 -> 1992 rows, outputs\preprocessing\…
INFO pipeline: Reading skipped: …
INFO pipeline: Preprocessing skipped: …
INFO pipeline: Reading skipped: …
INFO pipeline: Preprocessing ran: …
```

The third run adds `--overlay configs/demo/tighter-range.yaml`. Keys hash the configuration and the input fingerprint,
never the code: after a code change that alters outputs, existing outputs are reused until `pipeline.py --force`
recomputes them. Errors are one located line, and exit with code 1:

```
ERROR dare.cli: --set: reading.batch_rows: Input should be greater than 0
ERROR dare.cli: configs/my-rules.yaml: preprocessing.range.0.column: unknown column 'voltage'
ERROR dare.cli: merged config: dataset.reader: Field required (and 1 more error(s))
ERROR dare.cli: source=data/example/sensor.h5 batch=0 rows=0-?: source not found: no file to read
```

A failure inside a task is reported by Luigi with its traceback, located the same way, for example
`ContractError: source=data/in.h5 batch=0 rows=0-65535 column=pressure: dtype float64, expected float32`.

## Performance

Measured on an AMD Ryzen 7 7735HS (8 cores, 16 threads), 29.7 GB RAM, NVMe SSD, Windows 11 Pro, CPython 3.13.18,
with the locked environment, by:

```
uv run python scripts/benchmark.py --data <bench-dir> --scales 100 1000 10000
```

Scale k is k x 2,000 rows; scale 10,000 is 20 million rows, 457.8 MiB decoded. Every cell runs in a fresh process, and
its peak memory includes the import baseline of about 85 to 95 MiB. Peak RSS from 200,000 to 20 million rows, and wall
time at 20 million rows:

| Kind | Name | Prefetch | Peak RSS at scale 100 (MiB) | at scale 10000 (MiB) | Growth | Wall at scale 10000 (s) |
|---|---|---:|---:|---:|---:|---:|
| reader | hdf5 | 0 | 95.1 | 97.7 | +2.8 % | 1.785 |
| reader | hdf5 | 2 | 95.3 | 97.9 | +2.7 % | 1.416 |
| reader | root | 0 | 94.2 | 95.8 | +1.8 % | 2.322 |
| reader | root | 2 | 94.0 | 96.2 | +2.3 % | 1.867 |
| reader | parquet | 0 | 102.2 | 108.3 | +5.9 % | 0.744 |
| reader | parquet | 2 | 102.1 | 108.3 | +6.1 % | 0.400 |
| reader | arrow | 0 | 95.2 | 96.6 | +1.5 % | 0.541 |
| reader | arrow | 2 | 96.0 | 99.8 | +4.0 % | 0.362 |
| reader | arrow (memory map) | 0 | 99.4 | 554.4 | +457.6 % | 0.662 |
| reader | arrow (memory map) | 2 | 99.8 | 557.6 | +458.7 % | 0.398 |
| reader | csv | 0 | 104.6 | 106.1 | +1.4 % | 7.693 |
| reader | csv | 2 | 104.3 | 110.2 | +5.6 % | 7.264 |
| reader | jsonl | 0 | 112.9 | 119.0 | +5.4 % | 4.813 |
| reader | jsonl | 2 | 112.8 | 119.1 | +5.6 % | 4.291 |
| reader | npy | 0 | 90.5 | 90.7 | +0.2 % | 0.515 |
| reader | npy | 2 | 92.1 | 94.3 | +2.5 % | 0.350 |
| reader | npy (memory map) | 0 | 92.2 | 545.4 | +491.4 % | 0.561 |
| reader | npy (memory map) | 2 | 92.6 | 545.4 | +489.2 % | 0.540 |
| task | Reading | 0 | 108.2 | 113.2 | +4.6 % | 9.535 |
| task | Reading | 2 | 107.1 | 116.9 | +9.1 % | 8.066 |
| task | Preprocessing | 0 | 116.9 | 122.9 | +5.1 % | 10.148 |
| task | Preprocessing | 2 | 120.5 | 135.2 | +12.2 % | 9.613 |

Largest scale decodes to 457.8 MiB = 3.80 x the largest peak RSS at scale 100 (120.5 MiB); rows span 100x.
Faster prefetch at scale 10000 (a lead under 5% is a tie, which keeps the lowest):
- reader hdf5: 2 (0: 1.785 s, 2: 1.416 s)
- reader root: 2 (0: 2.322 s, 2: 1.867 s)
- reader parquet: 2 (0: 0.744 s, 2: 0.400 s)
- reader arrow: 2 (0: 0.541 s, 2: 0.362 s)
- reader arrow (memory map): 2 (0: 0.662 s, 2: 0.398 s)
- reader csv: 2 (0: 7.693 s, 2: 7.264 s)
- reader jsonl: 2 (0: 4.813 s, 2: 4.291 s)
- reader npy: 2 (0: 0.515 s, 2: 0.350 s)
- reader npy (memory map): 0 (0: 0.561 s, 2: 0.540 s)
- task Reading: 2 (0: 9.535 s, 2: 8.066 s)
- task Preprocessing: 2 (0: 10.148 s, 2: 9.613 s)

<details>
<summary>Every cell</summary>

| Kind | Name | Scale | Rows | Prefetch | Wall (s) | Million rows/s | Peak RSS (MiB) |
|---|---|---:|---:|---:|---:|---:|---:|
| reader | hdf5 | 100 | 200000 | 0 | 0.023 | 8.59 | 95.1 |
| reader | hdf5 | 100 | 200000 | 2 | 0.023 | 8.83 | 95.3 |
| reader | root | 100 | 200000 | 2 | 0.022 | 8.98 | 94.0 |
| reader | root | 100 | 200000 | 0 | 0.025 | 7.95 | 94.2 |
| reader | parquet | 100 | 200000 | 0 | 0.013 | 15.97 | 102.2 |
| reader | parquet | 100 | 200000 | 2 | 0.012 | 16.62 | 102.1 |
| reader | arrow | 100 | 200000 | 2 | 0.008 | 24.50 | 96.0 |
| reader | arrow | 100 | 200000 | 0 | 0.009 | 21.16 | 95.2 |
| reader | arrow (memory map) | 100 | 200000 | 0 | 0.011 | 17.95 | 99.4 |
| reader | arrow (memory map) | 100 | 200000 | 2 | 0.008 | 24.37 | 99.8 |
| reader | csv | 100 | 200000 | 0 | 0.068 | 2.96 | 104.6 |
| reader | csv | 100 | 200000 | 2 | 0.076 | 2.62 | 104.3 |
| reader | jsonl | 100 | 200000 | 2 | 0.053 | 3.74 | 112.8 |
| reader | jsonl | 100 | 200000 | 0 | 0.049 | 4.09 | 112.9 |
| reader | npy | 100 | 200000 | 0 | 0.008 | 25.60 | 90.5 |
| reader | npy | 100 | 200000 | 2 | 0.009 | 22.42 | 92.1 |
| reader | npy (memory map) | 100 | 200000 | 2 | 0.013 | 15.95 | 92.6 |
| reader | npy (memory map) | 100 | 200000 | 0 | 0.011 | 17.49 | 92.2 |
| task | Reading | 100 | 200000 | 2 | 0.186 | 1.07 | 107.1 |
| task | Reading | 100 | 200000 | 0 | 0.192 | 1.04 | 108.2 |
| task | Preprocessing | 100 | 199200 | 0 | 0.217 | 0.92 | 116.9 |
| task | Preprocessing | 100 | 199200 | 2 | 0.198 | 1.00 | 120.5 |
| reader | hdf5 | 1000 | 2000000 | 0 | 0.184 | 10.89 | 96.0 |
| reader | hdf5 | 1000 | 2000000 | 2 | 0.160 | 12.47 | 96.1 |
| reader | root | 1000 | 2000000 | 2 | 0.189 | 10.56 | 94.7 |
| reader | root | 1000 | 2000000 | 0 | 0.214 | 9.35 | 94.6 |
| reader | parquet | 1000 | 2000000 | 0 | 0.089 | 22.50 | 105.2 |
| reader | parquet | 1000 | 2000000 | 2 | 0.050 | 39.90 | 104.7 |
| reader | arrow | 1000 | 2000000 | 2 | 0.042 | 47.35 | 98.0 |
| reader | arrow | 1000 | 2000000 | 0 | 0.056 | 36.01 | 95.1 |
| reader | arrow (memory map) | 1000 | 2000000 | 0 | 0.072 | 27.71 | 140.5 |
| reader | arrow (memory map) | 1000 | 2000000 | 2 | 0.043 | 46.03 | 142.4 |
| reader | csv | 1000 | 2000000 | 0 | 0.624 | 3.21 | 106.4 |
| reader | csv | 1000 | 2000000 | 2 | 0.590 | 3.39 | 109.5 |
| reader | jsonl | 1000 | 2000000 | 2 | 0.507 | 3.94 | 122.2 |
| reader | jsonl | 1000 | 2000000 | 0 | 0.482 | 4.15 | 117.9 |
| reader | npy | 1000 | 2000000 | 0 | 0.054 | 37.32 | 90.6 |
| reader | npy | 1000 | 2000000 | 2 | 0.040 | 50.36 | 93.7 |
| reader | npy (memory map) | 1000 | 2000000 | 2 | 0.060 | 33.32 | 133.4 |
| reader | npy (memory map) | 1000 | 2000000 | 0 | 0.059 | 34.04 | 133.7 |
| task | Reading | 1000 | 2000000 | 2 | 0.870 | 2.30 | 113.2 |
| task | Reading | 1000 | 2000000 | 0 | 0.941 | 2.13 | 109.8 |
| task | Preprocessing | 1000 | 1992000 | 0 | 0.981 | 2.03 | 123.2 |
| task | Preprocessing | 1000 | 1992000 | 2 | 0.926 | 2.15 | 134.1 |
| reader | hdf5 | 10000 | 20000000 | 0 | 1.785 | 11.20 | 97.7 |
| reader | hdf5 | 10000 | 20000000 | 2 | 1.416 | 14.12 | 97.9 |
| reader | root | 10000 | 20000000 | 2 | 1.867 | 10.71 | 96.2 |
| reader | root | 10000 | 20000000 | 0 | 2.322 | 8.61 | 95.8 |
| reader | parquet | 10000 | 20000000 | 0 | 0.744 | 26.88 | 108.3 |
| reader | parquet | 10000 | 20000000 | 2 | 0.400 | 50.01 | 108.3 |
| reader | arrow | 10000 | 20000000 | 2 | 0.362 | 55.25 | 99.8 |
| reader | arrow | 10000 | 20000000 | 0 | 0.541 | 36.99 | 96.6 |
| reader | arrow (memory map) | 10000 | 20000000 | 0 | 0.662 | 30.23 | 554.4 |
| reader | arrow (memory map) | 10000 | 20000000 | 2 | 0.398 | 50.29 | 557.6 |
| reader | csv | 10000 | 20000000 | 0 | 7.693 | 2.60 | 106.1 |
| reader | csv | 10000 | 20000000 | 2 | 7.264 | 2.75 | 110.2 |
| reader | jsonl | 10000 | 20000000 | 2 | 4.291 | 4.66 | 119.1 |
| reader | jsonl | 10000 | 20000000 | 0 | 4.813 | 4.16 | 119.0 |
| reader | npy | 10000 | 20000000 | 0 | 0.515 | 38.82 | 90.7 |
| reader | npy | 10000 | 20000000 | 2 | 0.350 | 57.12 | 94.3 |
| reader | npy (memory map) | 10000 | 20000000 | 2 | 0.540 | 37.03 | 545.4 |
| reader | npy (memory map) | 10000 | 20000000 | 0 | 0.561 | 35.63 | 545.4 |
| task | Reading | 10000 | 20000000 | 2 | 8.066 | 2.48 | 116.9 |
| task | Reading | 10000 | 20000000 | 0 | 9.535 | 2.10 | 113.2 |
| task | Preprocessing | 10000 | 19920000 | 0 | 10.148 | 1.96 | 122.9 |
| task | Preprocessing | 10000 | 19920000 | 2 | 9.613 | 2.07 | 135.2 |

</details>

- **Memory.** Across the 100x span every default reader grew by at most 6.1 %, and the tasks at their shipped prefetch
  settings by 9.1 % (Reading) and 5.1 % (Preprocessing); Preprocessing at prefetch 2, not shipped, grew by 12.2 %.
- **Many batches.** One row group is written per batch, and a Parquet footer holds every row group's metadata, so DARE
  stores its data in part files of at most 256 row groups. A second run, `--scales 10 100 1000 --batch-rows 64`, takes
  both tasks from 313 to 31,250 batches; their peaks rose by 2.2 % to 4.6 %.
- **The one growing input.** A single Parquet input file's footer, held while the file is read, takes about 5 KiB per
  row group at five columns. Store an input of many thousands of row groups as a directory of part files, which the
  reader streams one file at a time.
- **Memory maps** grow with the file, so Arrow IPC and NPY read without a memory map by default.
- **Prefetch defaults:** Reading 2, Preprocessing 0. Preprocessing's lead for prefetch 2 sits on the 5 % threshold
  (5.3 % in this run's single cells), so six alternating repeats decide it: a median of 3.2 %, a tie. The method, the
  repeats and the readers this measurement corrected are in [`docs/performance.md`](docs/performance.md).

## Getting started

Install [uv](https://docs.astral.sh/uv/) 0.13.10, the version that wrote the lock file and that CI uses, then clone,
install, inspect the data, run, test, and inspect the outputs.

**Windows (PowerShell):**

```powershell
powershell -ExecutionPolicy ByPass -c "irm https://astral.sh/uv/0.13.10/install.ps1 | iex"
$env:Path = "$HOME\.local\bin;$env:Path"
git clone https://github.com/romeof/dare.git
cd dare
uv sync --locked
uv run python scripts/describe.py --config configs/workflow.yaml --overlay configs/formats/hdf5.yaml
uv run python pipeline.py --config configs/workflow.yaml --overlay configs/formats/hdf5.yaml
uv run pytest -q
uv run python scripts/describe.py --config configs/workflow.yaml --overlay configs/formats/hdf5.yaml --outputs
```

**Linux (bash):**

```bash
curl -LsSf https://astral.sh/uv/0.13.10/install.sh | sh
source $HOME/.local/bin/env
git clone https://github.com/romeof/dare.git
cd dare
uv sync --locked
uv run python scripts/describe.py --config configs/workflow.yaml --overlay configs/formats/hdf5.yaml
uv run python pipeline.py --config configs/workflow.yaml --overlay configs/formats/hdf5.yaml
uv run pytest -q
uv run python scripts/describe.py --config configs/workflow.yaml --overlay configs/formats/hdf5.yaml --outputs
```

The second line of each block makes the freshly installed `uv` visible to the same shell. Any other format runs the
same way with its overlay, e.g. `--overlay configs/formats/parquet.yaml`; outputs go to `outputs/` (ignored by git).
Override one value with `--set`, e.g. `--set outputs.root=D:/runs`; rules are lists, so change them through an overlay
such as `configs/demo/tighter-range.yaml`. `pipeline.py --force` recomputes every task.

## Testing

`uv run pytest -q` runs the suite in about half a minute; coverage is printed, not enforced. The tests sit at the
boundaries, each module answering one question:

| Module | Question |
|---|---|
| `tests/test_config.py` | Does every bad configuration fail before any task, naming its source file and dotted path? |
| `tests/test_contract.py` | Does each contract violation fail with its located message? |
| `tests/test_readers.py` | Does every reader read its example, round-trip bool, int and float data, handle zero rows, and fail with the right class, location and cause? |
| `tests/test_equivalence.py` | Do all seven formats yield identical values and dtypes? |
| `tests/test_rules.py` | Does each rule family do exactly its job, with int64 exactness and a per-row reference for the ordering rule? |
| `tests/test_streaming.py` | Does a failure in producer or consumer re-raise the identical exception, leaving no thread and a closed source? |
| `tests/test_atomic.py` | Does every failure leave neither a partial target nor a temporary directory? |
| `tests/test_storage.py` | Does the intermediate store one row group per batch, in part files of bounded size, and refuse a mismatched schema in any part? |
| `tests/test_stages.py` | Are outputs identical for batch sizes 1, 7, 1,000 and whole, byte-identical across reruns, and clean after a failure? |
| `tests/test_tasks.py` | Does Luigi rerun only what changed, nothing on an identical rerun, everything with `--force`? |
| `tests/test_pipeline.py` | Does the example match the hand-derived oracle, with the right summary, exit codes and error lines? |
| `tests/test_plugin.py` | Does a reader defined only in a test run through the full pipeline? |
| `tests/test_boundaries.py` | Does no workflow module name a format or a format library, and only the task module import Luigi? |
| `tests/test_data.py` | Do the committed examples match their checksums and their regeneration? |
| `tests/test_describe.py`, `tests/test_benchmark.py`, `tests/test_logconfig.py`, `tests/test_provenance.py` | Do the scripts, the logging setup and the manifest work as documented? |

The benchmark is a script, never part of the test run: `tests/test_benchmark.py` only exercises its wiring at the
smallest scale. CI ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)) runs the getting-started commands, then
`ruff check`, `ruff format --check` and `mypy`, on Windows and Linux with Python 3.12 and 3.13.

## License

MIT, see [LICENSE](LICENSE).
