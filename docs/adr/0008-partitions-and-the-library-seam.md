# ADR 0008: partitions, and DARE as a library

Status: accepted, amended by ADR 0009, ADR 0013 and ADR 0014

## Context

A project could not use DARE as a library: it had no public API, its runner lived in the command-line entry point, and a
project's own task had no way to obtain DARE's key, manifest and all-or-nothing publication. A source of many entities
of variable length, one file per station or one tree per run, had no expression either: a reader streamed one sequence
of rows, so a consumer could not tell where one entity ended, and no process could read one entity again on demand.

## Decision

- **Partitions.** A source is a sequence of partitions, each known by a label unique within it (`Partition`, a string);
  a flat source is one partition labelled `FLAT_PARTITION` (`""`). The label rides on the batch
  (`Batch.partition`), beside the columns and never as one. Amends [ADR 0001](0001-common-representation.md): the
  representation stands, and the label is metadata beside it.
- **An empty listing** (added 2026-12-26). A listing without a label was always the error "no partition to read". A
  reader class accepts one with `ACCEPTS_EMPTY_LISTING = True`, and its source then reads as empty: no batch, no
  partition end, a target whose manifest records no partition. For every other class the error stays. The class alone
  decides, no property and no instance, so no configuration does. A flat source still lists its one label, so an empty
  file stays one partition of no rows. DARE's own target reader accepts an empty listing and refuses a manifest that
  records rows but no partition, which the error caught before. Amends [ADR 0009](0009-resources-and-run-task.md), whose
  table held one partition.
- **Declared widening.** A reader may declare that it widens a column's stored integer dtype to the contract's
  (`Reader.widened`); `build_reader` refuses a declaration that names no int column of the contract, and the manifest
  records it as `widened`. Amends [ADR 0002](0002-data-contract.md): another stored type is still an error, unless the
  reader declares that integer widening.
- **Declared conversion** (added 2026-12-26). An integer widening was the only cast a reader could declare, so any other
  left no trace. A reader now also declares the columns it casts from another stored dtype in a way that can change a
  value, float64 to float32 say (`Reader.converted`); the manifest lists them as `converted`, and so does the resource's
  record. `build_reader` refuses a column the contract lacks, and one declared widened too, so `widened` still means
  that no value changed. The list is the reader's word, not a measurement: DARE sees the converted arrays only, never
  the stored dtype. No key reads it, so a target built before its reader's declaration is reused with the manifest it
  has. Amends [ADR 0002](0002-data-contract.md), [ADR 0009](0009-resources-and-run-task.md) and [ADR
  0016](0016-manifest-provenance.md).
- **Four hooks.** A flat reader implements `_find` and `_iter_raw`; a `PartitionedReader` implements `_find`,
  `_partitions` (the labels, from metadata only) and `_iter_partition` (one partition's units), and its final
  `_iter_raw` reads the partitions in natural order, recording each label before its first unit. The finals are
  `resolve`, `batches`, `partitions` and `read_partition`, and the internal `_listed` and `_validated`; registration
  refuses an override of any final of `Reader` or `PartitionedReader`, and a partition hook overridden by a flat reader.
  `build_reader` is the one place a configured reader is made; DARE's reader of its own targets is built by
  `src/dare/storage.py`. Amends [ADR 0003](0003-reader-contract-and-registry.md).
- **The envelope.** `produce` wraps a project's consumer in DARE's key, manifest and atomic target; Reading,
  Preprocessing and `produce` run through one core (`build_target` in `src/dare/stages.py`). A target of several
  partitions holds `index.json`, the rows of each label; the intermediate is read back through DARE's own target reader,
  partition by partition; every manifest records `partitions` and `widened`. Amends [ADR
  0004](0004-content-addressed-targets.md).
- **Batches per partition.** `rebatch` emits its rows when a batch of another partition arrives, so the last batch of
  each partition is shorter and a target holds at least one row group per non-empty partition; `stream` also serves a
  project's task. Amends [ADR 0005](0005-measured-streaming.md).
- **Re-read on demand.** `read_partition(label)` returns a generator of the partition's validated batches; every call
  opens its own handles and keeps nothing, so any process that builds the reader from the same `DatasetSection` reads
  the same batches.
- **The library.** `dare.__all__` is the public API; `load_config` loads a project's own root model with DARE's located
  errors; `run_workflow` runs DARE's DAG from the package, and `pipeline.py` is its command line. Importing `dare` loads
  no format library and no workflow engine.

## Consequences

- A project writes a reader, its sections and a consumer; DARE does the rest ([`docs/library.md`](../library.md),
  [`docs/partitions.md`](../partitions.md)).
- Existing keys and stored bytes are unchanged: no field joins a hashed section, a one-partition target keeps its layout
  without an index, and `dev/tests/test_pins.py` pins both.
- Manifests are compatible one way: DARE reads a manifest written before this change as one flat partition without
  widenings, while an earlier DARE refuses a manifest holding the two new fields as "not a manifest" and still finds its
  target complete under the same key; two versions therefore keep separate outputs roots or rebuild with `--force`.
  Amended 2026-12-26: an earlier DARE, which accepts no empty listing, loads the manifest of a target of no partition
  and cannot read that target ("no partition to read").
- Trade-offs: a partition is re-read whole, never a row range, and each re-read lists the source again; DARE's target
  reader re-reads its index and manifest and walks the part footers once per partition (left to a later benchmark); many
  short partitions mean many small row groups and part files; an order other than the natural one must be encoded in the
  labels; DARE's own targets are re-read by partition only through the internal `open_intermediate`.

## Alternatives

- A label column: it changes every contract and the stored schema, hence every key and the pinned bytes, and a rule
  could rewrite it.
- `(label, batch)` pairs in the stream: every stage's signature changes, and re-batching would still have to know the
  labels to keep a batch within one partition.
- One directory per partition in a target: many directories and part files for short partitions, and the index of rows
  still needed for re-reads.
- A registered target reader: a configuration names a format, while this reader reads DARE's own layout; registering it
  would let a configuration name an internal layout.
- A switch in the configuration for an empty listing (added 2026-12-26): whether a source may hold no partition is a
  fact of its reader, as the dtypes it reads are, and a switch would let a configuration hide a listing that failed to
  find any.
- A float column named in `widened` (added 2026-12-26): a manifest could no longer tell a cast that keeps every value
  from one that may not.
- The stored dtype in the manifest (added 2026-12-26): it can differ between the files of one source, and DARE never
  sees it.
