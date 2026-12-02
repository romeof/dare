# ADR 0005: streaming in fixed-size batches; every speed-up measured

Status: accepted

## Context

Inputs may be larger than memory. Readers yield their own granularity: a parser block of a text file, a stored record
batch, a row group, a chunk. A producer thread can overlap reading with processing, but only where the library releases
the GIL, and a memory map makes the file's pages count as resident memory. Neither gain can be assumed.

## Decision

- **Batches everywhere.** Every stage iterates batches; `rebatch` (`src/dare/streaming.py`) cuts any reader's units to
  exactly `batch_rows` rows (the last one shorter), passing a full-size unit through without a copy. Output layout and
  memory are then independent of the format.
- **One producer/consumer utility.** `Prefetcher` runs the source in a daemon thread at most `prefetch_batches` batches
  ahead (a semaphore bounds them), delivers every exception to the consumer as the identical object, stops when the
  consumer stops, and closes the source in its own thread; with `prefetch_batches: 0` the source runs in the calling
  thread. `stream` composes the two, for both stages and the benchmark's reader cells.
- **Defaults from measurement.** `scripts/benchmark.py` runs every cell in a fresh process. Each task's default
  `prefetch_batches` in `configs/workflow.yaml` is the faster of 0 and 2 for that task on the default input at the
  largest scale; a lead under 5 % is a tie, which keeps 0, the simpler. Where single runs fall on both sides of the
  threshold, series of six alternating runs per depth are measured, and the pooled median of every series decides. The
  rule is applied to each task separately, and the format overlays set no stream setting, so the defaults apply to
  every format; an overlay of one's own may still set `reading.prefetch_batches`.
- **No memory map by default.** Arrow IPC and NPY read through plain file reads; `memory_map: true` keeps the mapped
  path, measured beside the default.
- **Bounded library buffers.** The measurement found four readers whose memory grew with the input (Parquet, HDF5, CSV,
  JSON Lines), each fixed in its reader: Parquet reads one row group at a time without pre-buffering; HDF5 reads whole
  chunks with the chunk cache off; the two text parsers use 64 KiB blocks, coalesced into units of `batch_rows` rows
  before conversion.
- **Bounded file metadata.** A Parquet footer holds the metadata of every row group in its file, about 5 to 10 KiB per
  row group, and one row group is written per batch. The intermediate is therefore a directory of part files of at
  most 256 row groups (`src/dare/storage.py`), and the Parquet reader reads such a directory one file at a time. A run
  at a small `batch_rows` measures this term over tens of thousands of batches.

The measured numbers and the resulting defaults are in [`docs/performance.md`](../performance.md).

## Consequences

- Peak memory is a baseline, a few batches and one part file's metadata, flat as the input grows; a reader holding its
  whole input would show in the benchmark's growth column, and a per-batch term in its many-batch run. A single Parquet
  input file is the exception: its footer grows with its row groups (about 5 KiB each at five columns), so a large input
  is better stored as part files.
- Trade-offs: a per-batch overhead; 64 KiB parser blocks cost some speed on large text files, and a CSV row or JSON
  line longer than one block can fail to parse ("straddling object straddles two block boundaries"), so a file with
  longer rows needs a larger `dataset.options.block_size`, at the memory cost measured in `docs/performance.md`; a
  memory-mapped read can be faster when the file is already in the page cache, and stays available as an option.

## Alternatives

- Whole-file reads: simplest, bounded by memory.
- Always threaded: costs a thread and a handoff per batch where the library holds the GIL, for no gain.
