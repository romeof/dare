# ADR 0009: named resources, access modes and `run_task`

Status: accepted, amended by ADR 0013 and ADR 0015

## Context

A project's task read one dataset through `produce`. A task that needed more than its stream, such as an offset per
entity, a catalogue or a source's attributes, opened those files itself, outside the data contract, the key and the
manifest, and DARE's rules cleaned only DARE's own Preprocessing.

## Decision

- **Resources.** A `Resource` is a `DatasetSection` read in one access mode, its `access` (`AccessMode`): `stream`, whose
  batches drive the consumer and which alone carries `rules`; `lookup`, one partition whole on demand; `table`, a source
  of one partition read whole and kept for the run; `attrs`, the source's attributes. A task's resources form a bundle,
  a mapping of names to resources, each name one segment of a dotted path and never `stream`, the manifest's own
  section. Amends [ADR 0008](0008-partitions-and-the-library-seam.md): the library gains a second entry beside
  `produce`.
- **One stream per task.** A bundle streams exactly one resource; a second is a `ConfigError` at its `access`. A table
  holds one partition: a source of several is a `ReaderError`, since a partitioned source is read by lookup.
- **`run_task`.** It runs a project's task over a bundle: every resource's reader and the stream's rules are built
  before any target exists; a `ResourceConsumer` gets the `Resources` object in `begin`, through which it reads every
  resource but the stream by name; the stream's rules clean each batch before the consumer sees it and write
  `report.json`; every reader's session ends after `finish`, before the manifest is built. `produce` given a `Resource`
  is a `ValueError` naming `run_task`, which applies the access mode and the rules `produce` would ignore.
- **The bundle key.** `bundle_key` hashes every resource's section by name, its access mode and rules included, the
  `stream` section, the link and each project section by name. The link is the fingerprint of every file the
  resources' readers resolve, a file several read entered once, or the key of one upstream target, every file read
  then lying inside it. The order a bundle is written in changes no key. Amends [ADR
  0004](0004-content-addressed-targets.md): `task_key`, and with it every key of Reading, Preprocessing and `produce`,
  is unchanged.
- **The manifest's `resources`.** A task run through `run_task` records each resource's access mode, files and
  widenings by name; the field is written only when set, so every other manifest keeps its fields. Amends [ADR
  0004](0004-content-addressed-targets.md).
- **Checked at load.** The loader checks a top-level field as a `Resource` first, then as a non-empty mapping of
  resources (one task's bundle), then as a `DatasetSection`: a `Resource` is a `DatasetSection`, so tested the other
  way round its rules would go unchecked. A bundle's resources are checked at `<field>.<name>`, their rules at
  `<field>.<name>.rules`.

## Consequences

- A project's task reads several sources under one key and one manifest, its stream cleaned by DARE's rule families
  and its own ([ADR 0012](0012-registered-rule-families.md)); [`docs/library.md`](../library.md) shows a complete
  project on it.
- Existing keys and manifests are unchanged: no field joins a section hashed before, and `dev/tests/test_keys.py` pins
  `task_key`.
- A table's size and the number of files a lookup reads are the project's to bound: a lookup keeps its files open for
  the run ([ADR 0010](0010-reader-sessions.md)).
- Trade-off: one streamed resource per task; a task that needs two streams joined writes the join itself, in its
  consumer, over one stream and a lookup.

## Alternatives

- One `produce` call per source: no single key or manifest would cover what the task read.
- Several streamed resources merged by DARE: a merge order and a join that the project knows and DARE does not.
- An access mode per reader instead of per resource: one source could then be read in one mode only, by every task.
