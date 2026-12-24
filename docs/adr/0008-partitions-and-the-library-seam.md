# ADR 0008: partitions, and DARE as a library

Status: accepted, amended by ADR 0009, ADR 0013 and ADR 0014

## Context

A project could not use DARE as a library: it had no public API, its runner lived in the command-line entry point, and a
project's own task had no way to obtain DARE's key, manifest and all-or-nothing publication. A source of many entities
of variable length, one file per station or one tree per run, had no expression either: a reader streamed one sequence
of rows, so a consumer could not tell where one entity ended, and no process could read one entity again on demand.

## Decision

- **Partitions.** A source is a sequence of partitions, each known by a label unique within it (`Partition`, a string);
  a source without partitions is one partition labelled `FLAT_PARTITION` (`""`). The label rides on the batch
  (`Batch.partition`), beside the columns and never as one. Amends [ADR 0001](0001-common-representation.md): the
  representation stands, and the label is metadata beside it.
- **Declared widening.** A reader may declare that it widens a column's stored integer dtype to the contract's
  (`Reader.widened`); `build_reader` refuses a declaration that names no int column of the contract, and the manifest
  records it as `widened`. Amends [ADR 0002](0002-data-contract.md): another stored type is still an error, unless the
  reader declares that integer widening.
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
