# Adding a format

Reader sessions, `hold`, `attrs`, `DTYPES` and locations counted within a partition are recorded in [ADR
0010](adr/0010-reader-sessions.md).

## The reader contract

A reader receives an opaque `source` string (DARE reads it as a path only where a resource states it relative to its
upstream target, [Opt-ins](#opt-ins)), its own options, the contract columns and the batch size. It answers two
questions: which files does the source name (`_find`), and what are its stored units (`_iter_raw`). A source of several
partitions, entities of variable length each known by a label, derives from `PartitionedReader` and answers `_find`,
the labels of its partitions (`_partitions`, from metadata only) and one partition's stored units (`_iter_partition`)
instead: four hooks in all ([`docs/partitions.md`](partitions.md)). A reader that widens a stored integer dtype to the
contract's, an int32 column read as int64, declares it (`widened`), and so does one that casts a stored dtype in a way
that can change a value (`converted`, [Opt-ins](#opt-ins)); the manifest records both. The base class
`Reader` (`src/dare/readers/base.py`) does everything else, in methods a reader cannot override: it sorts the files in
natural name order and reports a missing source; it converts each unit, validates it against the contract and numbers
it, so every error carries `source=… batch=k rows=a-b column=c` (with `partition=p` after the source for a
partitioned source, the batch and rows counted within it); and it wraps the exception classes the reader's
library raises on a corrupt or foreign file (`LIBRARY_ERRORS`), keeping the original as the cause. A reader that reads
its files one after another calls `_begin_file(path)` before opening each, so an error names that file (the Parquet
reader does, for a part directory). Nothing in the contract assumes a file suffix, a single file, hierarchical keys,
tree branches or a flat table: the NPY reader reads a directory of files, the Parquet reader a file or a directory of
part files, the HDF5 reader a group of datasets, the ROOT reader the branches of a tree.

## Handles, attributes and dtypes

A reader opens each file or library handle through `self.hold(key, opener)`, entered by its own `with`: one key names
one handle and one opener. Outside a session `hold` is `opener()` itself; inside one (`Reader.session`, which `run_task`
opens around every resource), the first `with` on a key opens the handle and later ones share it, so a session lists the
source once and opens each file of a streamed or looked-up resource once, and a task does both once per resource, each
resource's reader having a session of its own; a pulled resource, read in a one-pass session, reopens a file pulled
again after another ([`library.md`](library.md#pulled-partitions)). A held file is shared by the session's reads, so a
read rewinds it first (`file.seek(0)`). A library that reads ahead on threads of its own, as pyarrow's streaming csv and
JSON parsers do, may still be reading after its parser closes, and that read would move a rewound file's next pass: such
a reader gives each pass a view of its own instead (`held.get_stream(0, held.size())`, read at its own offsets;
`rewound` in the built-in text readers). A file every partition reads is held around the per-partition holds, so a
one-pass session's sweep never closes it between partitions. A held handle's failing close surfaces in one of the three
places [`docs/partitions.md`](partitions.md#sessions) lists.

A streamed resource's held handle may be opened, read and closed by different threads when the stream prefetches. The
built-in readers' libraries allow it, each tested in `dev/tests/test_resources.py` with a file opened, read and closed
by three threads, and with a prefetching stream beside a lookup of the same file; a project reader that serves a
`stream` resource under `run_task` holds only handles whose library allows another thread, or its task runs at
`prefetch_batches: 0`.

A reader returns its source's attributes from `_attrs`, read inside the `with` of their handle: outside a session a held
handle closes at that `with`'s exit, so a mapping still reading from it fails. Keys are exactly `str` and values
exactly `str`, `int`, `float`, `bool` or `None`, so an `np.float64` is refused; `attrs()` returns a read-only copy, and
a reader without `_attrs` has none. An `attrs` resource may hand a reader an empty contract (`names == ()`), so a reader
whose source has attributes finds its files without the column names; through an empty contract `batches` and
`read_partition` refuse to read, with a `ReaderError` at the source. A reader declares the column dtypes it reads in
`DTYPES`, every one by default; the built-ins declare the fixed-width ones, and `build_reader` refuses a contract
column of another dtype. A reader of text or date-times converts them with `strings` and `datetime_counts`, which refuse
what a bare `astype` lets through: a missing value turned into text, a masked entry, or date-times counted in another
unit ([`library.md`](library.md#string-and-date-time-columns)).

`session`, `hold`, `attrs`, `_begin_partition` and `_located` are reserved: registration refuses a reader that defines
one, and an instance attribute of that name would hide the method.

## Opt-ins

What follows is off until a project turns it on. Each example is quoted from the tests that run it, which
`dev/tests/test_guides.py` checks.

**A source relative to its upstream target.** A resource of a task run through `run_task` may state its `source` as a
path inside its upstream target, so a moved outputs root changes no key through it:

```yaml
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
```

A reader implements nothing for it: it gets the path absolute and normalized, as
[`library.md`](library.md#a-source-relative-to-its-upstream-target) says. A format whose source is no path cannot be
read this way.

**A source that lists no partition.** An empty listing is the error "no partition to read", unless the reader's class
accepts one; the source then reads as empty:

```python
@register_reader
class SparseReader(BasinsReader):
    """The sample's reader over an archive that may hold no basin yet."""

    name = "basins-sparse"
    ACCEPTS_EMPTY_LISTING = True
```

`BasinsReader` (`dev/tests/basins.py`) reads one file that holds its partitions, so the file is there when no partition
is. A reader of one file per partition would find no file, which stays an error.
[`partitions.md`](partitions.md#the-listing) states what such a source leaves unchecked.

**A cast that can change a value.** A reader that makes one names the columns, and the manifest lists them as
`converted`:

```python
@register_reader
class DoublesReader(BasinsReader):
    """The sample's reader over an archive that stores each float32 column of the contract as float64."""

    name = "basins-doubles"

    def converted(self) -> frozenset[str]:
        return frozenset(column.name for column in self.columns if column.dtype is Dtype.FLOAT32)

    def _iter_partition(self, label: Partition) -> Generator[dict[str, NDArray[Any]], None, None]:
        for arrays in super()._iter_partition(label):
            yield arrays | {name: arrays[name].astype(np.float32) for name in self.converted()}
```

The declaration is owed for float64 to float32, an int64 to a float and stored text to a number. None is owed where no
value can change: an integer widening, which `widened` declares, float32 to float64, and `strings` and
`datetime_counts`, which keep every value or refuse; nor for a text format, which stores no dtype. Neither a constructor
nor a declaration opens the source, which need not exist when a configuration is checked: a reader answers from its
class, its options and the contract.

## Walkthrough

A new format is one reader module, its one registry line, and its test. The worked example in this repository is
[`dev/tests/test_plugin.py`](../dev/tests/test_plugin.py): a reader for a run-length text format that exists only in that
test, registered there and run through `pipeline.py`. The walkthrough below adds a reader for
[logfmt](https://brandur.org/logfmt), lines of `key=value` pairs.

1. Create `src/dare/readers/logfmt.py`. `SingleFileReader` supplies `_find` for a one-file source; `LIBRARY_ERRORS`
   lists the exceptions a malformed file raises; the file is opened through `self.hold` and rewound, a held file being
   shared by a session's reads, so the format opens each file once per session, save a pulled file pulled again
   after another; `require_columns` runs before the first unit; and each yielded unit owns its memory (never a buffer
   refilled after the yield, since prefetched units wait in a queue):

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
           path = self._file()
           with self.hold(path, lambda: path.open(encoding="utf-8")) as file:
               file.seek(0)  # a held file is shared by a session's reads: each starts at the beginning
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

2. Register it: add one line to `BUILTIN_MODULES` in `src/dare/readers/registry.py`, kept alphabetical (between
   `jsonl` and `npy` for logfmt); the registry imports the module when a workflow first names `logfmt`:

   ```python
   "logfmt": "dare.readers.logfmt",
   ```

3. Test it: create `dev/tests/test_logfmt.py`, which writes the example dataset as logfmt and runs it through the whole
   pipeline:

   ```python
   """The logfmt reader reads the example dataset and runs through the pipeline."""

   import json
   from pathlib import Path

   import generate

   import pipeline

   CONFIGS = Path(__file__).resolve().parents[2] / "configs"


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

4. Run it, then the whole suite and the lint:

   ```
   uv run pytest dev/tests/test_logfmt.py -q
   uv run pytest -q
   uv run ruff check .
   ```

The reader module, its registry line and its test make a new format work and tested. Beyond them, every built-in,
logfmt included, is listed in `docs/tasks/reading.md`: among the allowed values of `dataset.reader`, with a row per
option it takes. The distinctive words naming it or its library, if it has one, join the boundary test's vocabulary,
`FORMAT_WORDS` in `dev/tests/test_boundaries.py`: without them, that test misses an import of the format's module or
library in a workflow module, since its check of reader names reads string literals only. A common word stays out, as
`root` does, for which `uproot` and `ttree` stand: as a word, `root` would also match the DAG's root, the outputs root
and the root logger, and fail the test.

A built-in that also ships example data, as the seven initial readers do, touches `dev/scripts/generate.py` (`FILES`, a
writer function and its `WRITERS` entry), an overlay `configs/formats/<name>.yaml`, `data/example/` with its
`SHA256SUMS` (a full scale-1 generator run rewrites both), and the documents that name or count the example formats,
such as `docs/formats.md`, the README and `docs/testing.md`. The tests that run over every example format take that
list from the generator, so `dev/tests/helpers.py` needs no edit and they run the new format; where `dev/tests/test_readers.py`
branches per format, a format that behaves differently needs a branch of its own, for example for reader options
(`OPTIONS`), a missing column (`test_missing_column`), or a cut or foreign file (`truncated`, `foreign`).

The workflow, the data contract and Preprocessing are unchanged: `pipeline.py` reads the new format through its
registered name. A production reader would hand parsing to a library rather than loop over lines in Python. A project
that registers a reader in its own module, outside the package, uses it the same way through the public API
([`docs/library.md`](library.md)), whose sample reads a partitioned source.
