# ADR 0013: what a consumer is told, and pulled partitions

Status: accepted, amended by ADR 0015

## Context

A consumer saw batches and `finish`, nothing else. It could not tell where a partition ended without comparing labels,
and a partition without rows, or one the rules emptied, never reached it at all. It was told of no failure, so a file
it held open across calls kept the staging directory on Windows. A task that needed its partitions in an order of its
own, or handed to worker processes, had to stream every one in listing order.

## Decision

- **Partition ends.** A `PartitionConsumer` defines `end_partition(directory, label)`, called once per listed
  partition, in listing order, after its last batch and before the next partition's first: a partition without rows,
  and one the rules emptied, is ended with no batch before it.
- **Failures.** A `FailureConsumer` defines `abort(directory, error)`, called once when the run fails before `finish`
  returns: a reader, stream or rule error, DARE's refusal of a streamed partition, or a failing consumer call (`begin`,
  `consume`, `end_partition`, `finish`). It runs in the staging directory, which still exists and is removed after:
  `abort`, then the producer thread joined, then the directory removed. It never follows a `finish` that returned, so
  DARE's checks after it (a consumer that wrote `manifest.json` or `report.json`, the sessions' closes, the input check,
  the manifest, the publication) call no `abort`: the consumer has finished and holds nothing. An `Exception` that
  `abort` raises is logged at ERROR and attached as a note to the original error, which propagates; a
  `KeyboardInterrupt` or `SystemExit` it raises propagates in the original's place, the original its `__context__`, so
  an interrupt never becomes a note on an ordinary error a task graph would carry as that task's failure ([ADR
  0014](0014-project-task-graph.md)).
- **Three reserved names.** Each protocol is tested once per run by `isinstance`, which checks only that the method
  exists, so `begin`, `end_partition` and `abort` are reserved: a consumer's method of one of these names is called with
  the protocol's arguments and meaning, `end_partition` and `abort` by `produce` and `run_task`, `begin` by `run_task`
  alone. A consumer defining none of them runs as before. Amends [ADR 0008](0008-partitions-and-the-library-seam.md):
  `produce`'s consumer is told of partition ends and failures; and [ADR 0009](0009-resources-and-run-task.md): `begin`
  is among the calls a failure notice covers.
- **Pulled partitions.** A `random` resource is read by its consumer, each partition whole, on demand and in the
  consumer's own order, through `Resources.partitions` and `Resources.lookup`. A bundle is driven by exactly one
  resource, streamed or pulled: a `random` resource beside a `stream` one, or a second `random`, is a `ConfigError` at
  its `access`, and rules on it are refused, since rules bind to the streamed resource. A pulled task streams nothing:
  its consumer, a `ResourceConsumer` (else a `ValueError` before any build), is called `begin` and `finish` only, and
  its manifest records `partitions` as listed, `rows_in` 0, `rows_out` as `finish` returns, and no report. Amends [ADR
  0009](0009-resources-and-run-task.md).
- **A one-pass session for a pulled resource.** A retaining session would hold every pulled file until the run ends,
  against the open-file limit a lookup accepts; a one-pass session keeps one partition's files open at a time however
  many the consumer pulls, at the cost of reopening a file pulled again after another. Amends [ADR
  0010](0010-reader-sessions.md), whose session rule tied one pass to a resource read once. The pulled mode's claims are
  tested in `dev/tests/test_resources.py` (added 2026-12-25):
  - `test_a_pulled_resource_keeps_one_partitions_files_open_at_a_time`: a file closes before the next one opens;
  - `test_a_file_pulled_again_after_another_is_reopened`: two pulls in a row share one open, a pull after another
    partition's opens the file again, and each gives the whole partition;
  - `test_a_worker_thread_reads_through_its_own_reader`: a worker's reader opens and closes a handle of its own beside
    the consumer's;
  - `test_a_pulled_driver_under_each_upstream_form`: a task pulling another's target links to it by its files, by the
    target or by a mapping, and publishes the same data with `rows_in` 0;
  - `test_a_second_random_resource_is_refused`: one resource drives a bundle, so a second `random` one is refused at its
    `access`.
- **Other threads and processes.** `Resources` serves the consumer's thread only, since a reader in a session serves
  one read at a time. A worker thread or process builds its own reader from the resource's section (`build_reader`)
  and calls `read_partition(label)`, which keeps nothing between calls outside a session. The driving process alone
  owns the staging directory and writes the manifest; a worker returns arrays, or writes files under the directory the
  consumer was given, closed before `finish` returns. Amended 2026-12-26: `Resources.section(name)` returns that
  section, whatever the access mode; for a `source` relative to its upstream target ([ADR
  0015](0015-project-task-keys.md)) it is a copy that holds the absolute path, and `build_reader` refuses the configured
  one.
- **The working directory.** While the outputs root or a source is relative, no consumer call changes the working
  directory, even for a moment; whatever the paths, none returns with it inside the staging directory. DARE reads a
  relative root and relative sources against the working directory throughout the run: at the call, in every stream
  read (in the producer thread while the consumer's calls run, when the stream prefetches), in every `Resources` read,
  and after `finish`, through the manifest, the publication and the cleanup; and Windows neither renames nor removes a
  directory a process works in. Amended 2026-12-26: a `source` relative to its upstream target starts at that target,
  and the call binds it to the target's absolute path, so a later change of directory does not move it.

## Consequences

- A consumer writes one file per partition at its end, an empty partition included, and drops what it holds when told
  of a failure; a file it closes in `abort` no longer keeps the staging directory on Windows.
- A pulled task hands partitions to workers in any order: the third sample of [`docs/library.md`](../library.md) pulls
  in reverse listing order and has a spawned process read one partition again.
- Consumers of two methods, and the base's three-method `ResourceConsumer`, run unchanged.
- Limits: the rows the re-batcher still holds for a partition when a stream fails reach no consumer, nor does that
  partition's end; a failure after `finish` returns calls no `abort`; a pulled task records `rows_in` 0, since nothing
  was streamed; a pulled file is reopened when pulled again after another; a working-directory change before `finish`
  returns can fail a read, with `abort`, and one in `finish` breaks the build afterwards, with no `abort`, the staging
  directory staying until the next build of that target.

## Alternatives

- A label comparison in each consumer: every consumer would track the previous label, and empty partitions would still
  never arrive.
- A `try` in the consumer: it sees neither a reader error raised in the producer thread nor DARE's refusals.
- A context-manager consumer: every existing consumer would change, where the protocols leave them as they are.
- A retaining session for a pulled resource: every pulled file open until the run ends.
- Shuffling, sharding, sampling and row ranges: not added; a consumer orders its pulls itself.
