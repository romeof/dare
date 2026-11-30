# Reading

## Purpose

Read the input through its registered reader, check every batch against the data contract, and store the result as the
pipeline's intermediate, so Preprocessing never touches the input format.

## Output

`<outputs.root>/reading/<key>/`, published all or nothing:

- `data.parquet/`: a directory of part files (`part-000000.parquet`, `part-000001.parquet`, …) of at most 256 row
  groups each; the contract columns in contract order, Zstandard-compressed, one row group per batch of
  `reading.batch_rows` rows (the last one shorter).
- `manifest.json`: task, key, the `dataset` and `reading` sections with their hashes, every input file with its size and
  sha256, the git commit and dirty flag of the code (or null), Python, DARE and dependency versions, rows in and out,
  start and end times and wall time.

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
   (`src/dare/storage.py`). The manifest is written last, and the directory is published in one step.

Code: `src/dare/stages.py` (`run_reading`), wired as a Luigi task in `src/dare/tasks.py`.

## Data Conditions

- The source must name at least one file; otherwise the run stops before any task with a located error.
- Every contract column must be present (`require_columns`), with the declared dtype, as 1-D arrays of equal length.
  Columns outside the contract are ignored.
- Only float columns may hold missing values (NaN, or a null in a text format); a missing value elsewhere is a located
  error.
- JSON Lines has no header: a contract key absent from a row reads as a null.
- CSV and JSON Lines are parsed in blocks of `dataset.options.block_size` bytes (default 64 KiB), and a row may cross at
  most one block boundary: a row longer than one block fails as a library error ("straddling object straddles two
  block boundaries") whenever its position makes it cross two. Set `dataset.options.block_size` above the longest row.
- A Parquet source is one file or a flat directory of part files, read in name order. One file's footer, held while the
  file is read, grows with its row groups (about 5 KiB per row group at five columns, measured in
  `docs/performance.md`): store an input of many thousands of row groups as part files.
- A zero-row input writes one part file with the schema and no rows.
- Library failures (a truncated, corrupt or foreign file, unparseable text) are raised as `ReaderError` naming the
  source, batch and rows, with the library's exception as the cause.

## Parameters

| Parameter | Meaning |
|---|---|
| `dataset.reader` | registered reader name: `hdf5`, `root`, `parquet`, `arrow`, `csv`, `jsonl`, `npy` |
| `dataset.source` | the reader's source string: a file, a directory of Parquet part files, or the directory of an NPY dataset |
| `dataset.options` | the reader's own options, e.g. `dataset.options.group` (hdf5), `dataset.options.tree` (root), `dataset.options.memory_map` (arrow, npy), `dataset.options.block_size` (csv, jsonl) |
| `dataset.columns[i].name`, `.dtype`, `.role`, `.nullable`, `.unit` | the data contract |
| `reading.batch_rows` | rows per batch and per row group |
| `reading.prefetch_batches` | batches read ahead by a producer thread; 0 reads in the calling thread |
| `outputs.root` | the directory holding every task output |
