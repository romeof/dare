# Partitions

A source is a sequence of partitions: entities of variable length, such as one file per station, each known by a label
unique within its source. A flat source, whose one partition has no name, lists one label, `FLAT_PARTITION` (`""`), and
is read by the same code; only a reader class that accepts an empty listing lists none ([The listing](#the-listing)).
Every reader streams partitions, and every target records them.

Reader sessions, `hold`, `attrs` and locations counted within a partition are recorded in [ADR
0010](adr/0010-reader-sessions.md), the keyless ordering rule in [ADR 0012](adr/0012-registered-rule-families.md), and
partition ends and pulled partitions in [ADR 0013](adr/0013-consumer-protocol.md).

## The label on the batch

A `Batch` carries the label of the partition its rows belong to, `batch.partition`, beside its columns and never as one:
the column names, dtypes and the stored schema are those of the contract alone. The label is read-only, kept by
`select`, by the rules and by re-batching, so no holder of a batch relabels it.

## Natural order

`partitions()` returns the labels in natural order, compared as `natural_key` compares a file name: digit runs as
numbers, before text runs, text runs as case-sensitive text, so `s1`, `s2`, `s10`. The order is deterministic and the
same in every process; a project that needs another order encodes it in its labels.

## The reader

A partitioned reader derives from `PartitionedReader` and implements two hooks beside `_find`:

- `_partitions()`, the labels in any order, read from metadata only, never from the payload;
- `_iter_partition(label)`, the stored units of one partition, one at a time, with the duties `_iter_raw` has for a flat
  reader: every handle opened in a `with`, `require_columns` before the first unit, the contract columns projected by
  name, `_begin_file(path)` before each file it reads in turn.

`Reader`'s final methods hold the checks no reader may skip: `resolve` (the files, in natural name order), `batches`
(the stream), `partitions` and `read_partition` (below), `session`, `hold` and `attrs` ([Sessions](#sessions)), and the
internal `_listed` (the listing's checks), `_validated` (conversion, the data contract and the label of every unit),
`_begin_partition` (the location's restart at each partition) and `_located` (a library error as a located
`ReaderError`, shared by `_listed` and `attrs`). `PartitionedReader`'s final `_iter_raw` reads the partitions in
`partitions()` order and records each label before its first unit, so every unit, and every batch, holds the rows of
one partition. Registration refuses an override of any of them, so `session`, `hold`, `attrs`, `_begin_partition` and
`_located` are five names a reader may no longer define, and it refuses a reader that overrides a partition hook
without deriving from `PartitionedReader`: a flat reader cannot list partitions its stream does not read.
A partitioned reader of one file derives from both bases, this one first: `class X(PartitionedReader,
SingleFileReader)`.

## The listing

`partitions()` lists the source once per call outside a session, and once per session inside one, which keeps the
listing. An empty listing, unless the reader's class accepts one, a label that is not a string, a label listed twice, or
an `OSError` or library error raised while listing is a `ReaderError` at the configured source, batch 0, row 0. Each
label is a small value that pickles, so a listing can be handed to other processes.

A class accepts an empty listing with `ACCEPTS_EMPTY_LISTING = True`, as [`library.md`](library.md#the-reader) shows.
Its source then reads as empty: no batch, no partition end, a table of no rows, a lookup that lists no label. The
limits:

- **Columns unchecked.** No partition is read, so nothing compares the source's columns with the contract; only
  Preprocessing compares its input's stored schema.
- **A failed listing looks the same.** DARE cannot tell a source that holds no partition from a listing that failed to
  find any, so a reader raises in `_partitions` when its source cannot be listed. A key hashes no code: a target
  published over such a listing is reused after the reader is corrected, until it is rebuilt or removed.
- **The second listing.** DARE's own tasks and `produce` list the input again for the stream. Should that listing come
  back empty, every recorded partition is left without rows, where the run failed before; only Reading, and `produce`
  without `upstream`, then check that the input files are unchanged.
- **A file is still needed.** A source that names no file is an error, and a reader of one file per partition has no
  file when it has no partition, so it needs one that is always there.

## The re-read

`read_partition(label)` reads one partition again, whole, and returns a generator of its validated batches in stored
order, each stamped `label`, rows numbered from 0 for this read. A label the source does not list is a `ReaderError`
raised by the call itself.

- **Units, not batches of `batch_rows`.** The batches are the reader's units as `batches()` yields them, not re-cut: a
  partition without rows yields no batch where the reader yields no unit, and a zero-row batch where it yields an empty
  one.
- **Nothing kept between calls, outside a session.** Each call lists the source again and opens its own handles,
  released when the generator ends or is closed, so repeated calls give identical values and dtypes; inside a session
  the listing and the handles are the session's. A worker process builds the reader from the same section
  (`build_reader`), under `run_task` the one `Resources.section` returns, and reads the same batches;
  `dev/tests/test_partitions.py` proves it in a spawned process.
- **One read at a time per reader.** Errors are located through the reader's `location`, as in the stream, so a reader
  serves one read at a time for exact locations; concurrent reads use one reader each. Reads sharing a held handle take
  it in turn. Inside a session, a read started while another read of the reader is suspended is a `ValueError`, and a
  reader's reads end before its session starts: a read started before it, or resumed after it, lies outside its
  guarantees.
- **Cost.** Outside a session, a loader that re-reads every partition per pass lists the source once per partition
  read, since nothing is kept between calls; a later benchmark measures it. A task run through `run_task` lists each
  source once, in its session.
- **Pulled.** A task driven by a `random` resource reads its partitions this way, through `Resources.lookup`, in the
  consumer's own order and inside that resource's one-pass session; a worker process builds its own reader from the
  section `Resources.section` returns and calls `read_partition` ([`library.md`](library.md#pulled-partitions)).

## Sessions

`reader.session(retain=...)` is a context manager under which a reader lists its source once and shares its handles. A
reader opens each handle through `self.hold(key, opener)`, entered by its own `with`: outside a session it is
`opener()` itself; inside, the first `with` on a key enters `opener()` and keeps its value, and every later `with` on
that key gets that value, so one key names one handle and one opener, and a nested `with` on one key never frees it
early. A retaining session (`retain=True`, a `lookup` resource's) keeps every handle until it ends; a one-pass session,
a streamed or pulled resource's, closes its idle handles before it opens a key it does not hold, so it keeps one
partition's files open at a time, and a pulled resource reopens a file pulled again after another. A file every
partition reads is held around the per-partition holds, so no sweep closes it between partitions. A session inside a
session of one reader is a `ValueError`; `run_task` reads each resource in a session of its own and ends them after
`finish`.

A held handle's failing close surfaces in one of three places:

- at the session's end: the run fails and publishes nothing, the failure attached as a note to an exception already
  propagating;
- at the next file, for a one-pass session's sweep: the read fails there;
- at `close()` of a read left suspended past the session's end, whose last `with` closes the handle: with an ERROR
  record.

A registered reader is the public path. DARE's own targets are re-read by partition through the internal
`dare.storage.open_intermediate`, which the public API does not export.

## The stream

`batches()` reads the partitions in `partitions()` order. `rebatch` (`src/dare/streaming.py`) cuts the stream into
batches of exactly `batch_rows` rows and emits the rows it holds when a batch of another partition arrives: a batch
never spans two partitions, the last batch of each partition is shorter, and a stream of one partition is cut as it was
before partitions existed. Zero-row batches are skipped, so a partition without rows reaches a consumer as no batch.
With `batch_rows` 4 and partitions `a`, `b`, `c` of 5, 3 and 6 rows, the stream is `a:4, a:1, b:3, c:4, c:2`. An error
located in the stream names the partition after the source (`partition=<label>`) and counts its batch and rows within
that partition.

A project's `PartitionConsumer` is told where each partition ends: `end_partition` once per listed label, in listing
order, after its last batch, so a partition without rows, or one the rules emptied, is ended with no batch before it.
When a stream fails, the rows `rebatch` still holds for a partition reach no consumer, nor does that partition's end
([`library.md`](library.md#the-consumer)).

## The index of DARE's targets

A Reading or Preprocessing target of more than one partition holds `index.json` beside `data.parquet/`: every label in
stream order with its rows, a partition without rows included.

```json
{"partitions": [{"label": "a", "rows": 5}, {"label": "b", "rows": 0}, {"label": "c", "rows": 6}]}
```

A partition is a contiguous range of the stored rows: the index records them as they pass to the writer, and a partition
the first listing lacks, or one that resumes after a later one, fails the build with a `TargetError`. DARE's target
reader (`dare.storage.open_intermediate`) reads a target partition by partition: it skips whole row groups by their
footer row counts up to the partition's first row and stops at its last. It checks the index against the manifest and
refuses, each as a `TargetError` naming the file:

- an index that is not exactly `{"partitions": [{"label": <string>, "rows": <int >= 0>}, ...]}`, a boolean `rows`
  included, or not JSON;
- an index beside no manifest, or whose labels differ from the manifest's `partitions`;
- an index whose rows do not sum to the manifest's `rows_out`, the rows the target stores; without this check an index
  short of the stored rows would end the stream early;
- a manifest of several partitions without an index;
- a manifest that records rows but no partition, beside no index.

A partition boundary inside a row group, or a range of rows ending beyond the stored rows, is a `ContractError` naming
the part. A split moved along row-group edges that keeps the labels and the total stays undetectable, since the manifest
records no rows per partition.

**Costs.** The target reader re-reads and re-checks `index.json` and the manifest once per partition, and walks the part
footers per partition, so a stream of P partitions over parts of many row groups reads P times the footers; a one-pass
cursor would read them once. Both are left to a later benchmark.

**Storage.** No batch spans two partitions and each batch is one row group, so a target holds at least one row group per
non-empty partition: many short partitions mean many small row groups and part files, each with its footer bytes, and a
per-batch overhead in every task.

## The manifest

Every manifest records `partitions`, the labels in stream order with the empty ones, and `widened`, the columns whose
stored integer dtype the reader widens to the contract's (declared through `Reader.widened`, checked against the
contract by `build_reader`). `converted`, the columns the reader declares that it casts (`Reader.converted`, checked
there too; [`library.md`](library.md#the-reader) says which casts to declare), is present only when it declares any. A
manifest written before partitions existed reads as one flat partition without widenings. The labels and declarations
are those of the task's own reader: Preprocessing keeps the labels of its input, and widens and converts nothing.

## One partition

A source of one partition, flat or labelled, writes no index: its target keeps the layout and the row groups it had
before partitions existed, and its manifest records the one label, which DARE's target reader takes from it. A source
that lists none writes no index either: the manifest records `partitions` `[]`, the one part file holds the schema
alone, and DARE's target reader lists no label.

## The rules at a boundary

Preprocessing applies its rules to the whole stream, as before: a rule never sees a batch of two partitions, and the
keyed ordering rule's running maximum per key carries from one partition to the next, never reset at a boundary, while
the keyless ordering rule keeps one running maximum per partition, restarted at each. A `fail` rule's `RuleError` names
the partition, the batch within it and the row. Preprocessing's `report.json` keeps its content: rows in and out,
drops, fills and first rows, with no partition field; a project task's report over several partitions adds them
([`library.md`](library.md#the-report)).
