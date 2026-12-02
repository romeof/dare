# Reading

## Purpose

Read the input through its registered reader, check every batch against the data contract, and store the result as the
pipeline's intermediate, so Preprocessing never touches the input format.

## Output

`<outputs.root>/reading/<key>/`, published all or nothing:

- `data.parquet/`: a directory of part files (`part-000000.parquet`, `part-000001.parquet`, …) of at most 256 row
  groups each; the contract columns in contract order, Zstandard-compressed, one row group per batch of
  `reading.batch_rows` rows (the last one shorter).
- `manifest.json`: task, key, the `dataset` and `reading` sections with their hashes; every input file with its
  absolute path, size and sha256; the output path as configured; the git commit (null in a repository without a
  commit) and dirty flag of the code, or null outside a repository (the git commands are bounded at 60 s); Python, DARE
  and dependency versions, rows in and out, start and end times and wall time.

The key hashes the `dataset` and `reading` sections and every resolved input file's absolute path, size and
modification time (`src/dare/keys.py`).

## Logic

1. `build_reader` makes the reader `dataset.reader` names, its options validated by the reader's own model.
2. The reader yields its stored units; `Reader.batches` converts each to NumPy arrays and validates it against the
   contract (`src/dare/contract.py`).
3. `rebatch` cuts the stream into batches of exactly `reading.batch_rows` rows; with `reading.prefetch_batches > 0` a
   producer thread reads ahead that many batches (`src/dare/streaming.py`).
4. Each batch is written as one row group, and a part file closes after 256 of them: a Parquet footer holds the
   metadata of every row group in its file, so bounded parts keep the writer's and the next reader's memory bounded
   (`src/dare/storage.py`). After the stream, the inputs are resolved and stat-ed again; a file added or removed, or a
   size or modification time that differs from the key's fingerprint, fails the task with a located error naming the
   file. The manifest is written last, and the directory is published in one step.

Code: `src/dare/stages.py` (`run_reading`), wired as a Luigi task in `src/dare/tasks.py`.

## Data Conditions

- The source must name at least one file; otherwise the run stops before any task with a located error.
- The inputs must not change while the task runs: a file added or removed, or a size or modification time that differs
  from the key's fingerprint after the stream, fails the task with a located error naming the file (Logic, step 4).
- Every contract column must be present (`require_columns`), with the declared dtype in native (little-endian) byte
  order (convert a big-endian array first), as 1-D arrays of equal length. Columns outside the contract are ignored.
- Only nullable float columns may hold missing values (NaN, or a null in a text format); a missing value elsewhere is a
  located error.
- JSON Lines has no header: a contract key absent from a row reads as a null.
- CSV and JSON Lines are parsed in blocks of `dataset.options.block_size` bytes (default 64 KiB), and a row may cross at
  most one block boundary: a row longer than one block fails as a library error ("straddling object straddles two
  block boundaries") whenever its position makes it cross two. Set `dataset.options.block_size` above the longest row.
- A Parquet source is one file or a flat directory of part files, read in natural name order (`part-2` before
  `part-10`): names compare run by run, digit runs as numbers and other runs as case-sensitive text, a digit run before
  a text run (a name without digits is one text run), and names that still tie keep plain case-sensitive text order
  (`part-01` before `part-1`), so the order is the same on Windows and Linux; `*.parquet` matches case-sensitively on
  both. One file's footer, held while the file is read, grows with its row groups (about 5 KiB per row group at five
  columns, measured in `docs/performance.md`): store an input of many thousands of row groups as part files.
- File suffixes (`.parquet`, `.npy`) match case-sensitively on both platforms: `part-c.PARQUET` or `humidity.NPY` is
  not read.
- A zero-row input writes one part file with the schema and no rows. A 0-byte or blank (whitespace-only) JSON Lines
  file and a header-only CSV are zero-row inputs; a 0-byte CSV fails as a library error (no header).
- Library failures (a truncated, corrupt or foreign file, unparseable text) are raised as `ReaderError` naming the
  source (the part file, for a Parquet part directory), batch and rows, with the library's exception as the cause.
- One run per outputs root: two runs sharing a root may build the same key at once; the one that publishes second fails
  with a located `TargetError`, and its summary reports only its own work. Two runs that sweep one leftover at once may
  also fail with a raw `FileNotFoundError`. The sweep asks this machine's processes only: on an outputs root shared
  across machines or containers, it may remove a live build's temporary directory.

## Parameters

Every key is validated at startup; an unknown key is refused.

| Parameter | Meaning | Type | Default | Allowed |
|---|---|---|---|---|
| `dataset.reader` | registered reader name | string | required | `hdf5`, `root`, `parquet`, `arrow`, `csv`, `jsonl`, `npy` |
| `dataset.source` | the reader's source string: a file, a directory of Parquet part files, or the directory of an NPY dataset | string | required | a source naming at least one file |
| `dataset.options` | the reader's own options, below; `parquet` takes none | mapping | empty | the reader's own keys |
| `dataset.options.group` | hdf5: the group holding one dataset per column | string | `/` | a group of the file |
| `dataset.options.tree` | root: the TTree holding one branch per column | string | required | a tree of the file |
| `dataset.options.memory_map` | arrow, npy: read through a memory map | bool | `false` | `true`, `false` |
| `dataset.options.block_size` | csv, jsonl: bytes parsed per block | int | 65,536 | 1 to 2^31 - 1 |
| `dataset.columns` | the data contract, one entry per column | list | required | at least one column; unique names |
| `dataset.columns[i].name` | the column's name in the source | string | required | unique |
| `dataset.columns[i].dtype` | the column's dtype | string | required | `int64`, `int32`, `float64`, `float32`, `bool` |
| `dataset.columns[i].role` | what the column holds | string | required | `time`, `key`, `value` |
| `dataset.columns[i].nullable` | whether NaN marks a missing value | bool | `false` | `true` on float columns only |
| `dataset.columns[i].unit` | the unit, shown by `scripts/describe.py` | string | none | any |
| `reading.batch_rows` | rows per batch and per row group | int | required | above 0 |
| `reading.prefetch_batches` | batches read ahead by a producer thread; 0 reads in the calling thread | int | required | 0 or more |
| `outputs.root` | the directory holding every task output | string | required | a path |
