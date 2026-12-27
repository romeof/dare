# ADR 0010: reader sessions, held handles, attributes and declared dtypes

Status: accepted, amended by ADR 0013

## Context

A task over several resources reads each one many times: one lookup per partition. Outside a session, every read lists
its source again and opens its own handles ([ADR 0008](0008-partitions-and-the-library-seam.md) keeps nothing between
reads). A reader had no way to return its source's attributes, nor to say which dtypes it reads, and a located error
counted batches and rows from the stream's start, so an error deep in one partition named a row no partition holds.

## Decision

- **Sessions.** `Reader.session(retain=...)` is a context manager under which a reader lists its source once and shares
  its handles. A reader opens every file or library handle through `self.hold(key, opener)`, entered by its own `with`:
  outside a session it is `opener()` itself; inside, the first `with` on a key opens the handle and keeps it, and every
  later `with` on that key shares it. A retaining session, a `lookup` resource's, keeps every handle until it ends; a
  one-pass session, a streamed resource's, closes its idle handles before it opens a key it does not hold, so it keeps
  one partition's files open at a time. `run_task` reads each resource in a session of its own and ends them after
  `finish`. Inside a session a reader serves one read at a time: a read started while another is suspended, or a
  session inside a session of one reader, is a `ValueError`.
- **Attributes.** `_attrs` returns the source's attributes, read inside the `with` of their handle; `attrs()` returns a
  read-only copy whose keys are exactly `str` and values exactly `str`, `int`, `float`, `bool` or `None`.
- **Declared dtypes.** A reader declares the column dtypes it reads in `DTYPES`, every one by default; `build_reader`
  refuses a contract column of another dtype at `<path>.columns.<index>.dtype`.
- **Five reserved names.** `session`, `hold`, `attrs`, `_begin_partition` and `_located` are final: registration
  refuses a reader that defines one. Amends [ADR 0003](0003-reader-contract-and-registry.md).
- **Locations within a partition.** A located error names the partition after the source (`partition=<label>`) and
  counts its batch and rows within that partition. Amends [ADR 0002](0002-data-contract.md).
- **A view per pass for the text readers.** The CSV and JSON Lines readers hold one `pa.input_stream` per file and give
  each pass a view of its own (`held.get_stream(0, held.size())`, read at its own offsets, never closed), not a
  `seek(0)` of the shared stream. The design first rewound the held stream; pyarrow's streaming CSV and JSON parsers
  read ahead on a thread of their own and keep reading after the parser closes, so a late read moved the shared
  position after the next pass had rewound it, and that pass parsed from mid-file. Measured with pyarrow alone on a
  20,000-row file (a header pass for CSV, a parse, an abandoned parse and a re-read; 600 runs per cell): a rewind failed
  4 of 600 runs for CSV at 4 KiB blocks and 0 at 64 KiB, 0 for JSON Lines at 4 KiB and 4 at 64 KiB; a view per pass
  failed 0 of 600 in each of the four cells. A compressed file cannot seek: it holds one stream it never reads and
  opens one per pass.

## Consequences

- A task run through `run_task` lists each source and opens each file of a streamed or looked-up resource once per
  resource: each resource's reader has a session of its own, so two resources over one source list and open it twice
  (amended 2026-12-25).
- A lookup keeps every file it reads open until the run ends, with each open file's metadata in memory (a Parquet
  part's footer), counting toward the process's open-file limit: at the limit the next open fails, publishing nothing,
  and the staging directory may stay until the next build of that target. This follows from the design and is not
  measured; [`docs/library.md`](../library.md) gives the remedy.
- A streamed resource's handle may be opened, read and closed by different threads when the stream prefetches. Every
  built-in reader's library allows it, tested per reader in `dev/tests/test_resources.py` since 2026-12-25: a file
  opened, read and closed by three threads, its data equal to a one-thread read, and a prefetching stream beside a
  lookup of the same file. A project reader whose library does not allow it runs at `prefetch_batches: 0`.
- A held handle's failing close fails the run at the session's end, fails the next read of a one-pass session, or, for
  a read left suspended past its session, is logged at ERROR when that read is closed
  ([`docs/partitions.md`](../partitions.md#sessions)).
- Trade-offs: a reader in a session serves one read at a time, so concurrent reads use one reader each; a compressed
  text file costs one open per pass and one more.

## Alternatives

- A cache of open handles in each reader: every format would implement it, where `hold` puts one implementation in the
  base class.
- Reopening per read, as outside a session: correct, but one listing and one open per partition looked up.
- A path per pass for the text parsers: two opens per read, which the session exists to avoid.
