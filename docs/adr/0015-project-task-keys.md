# ADR 0015: a project task's keys: several upstreams, `task_target`, `rebuild` and key stability

Status: accepted

## Context

A task reading two upstream targets had two links to choose from: one upstream's key, every file it read then lying
inside that one target, or the fingerprint of every file, which re-stats files an upstream's key already covers. A
project could not name a target before its task ran, to hand it to another process or to test for it, nor renew one
target under its key.

## Decision

- **Several upstreams.** `run_task`'s `upstream` takes a third form beside `None` and a target: a mapping of resource
  names to upstream targets. Each named resource's files lie inside its own target; every other resource's files are
  fingerprinted; the link hashes both, `{"fingerprint": [...], "upstreams": {<name>: <key>}}`. The manifest records each
  named target's key in `upstream_keys`, and `upstream_key` stays `None`. A mapping that is empty, or names a resource
  the bundle lacks, is a `ValueError` before any source is resolved. After the stream, only the fingerprinted files are
  checked against the fingerprint, since a file inside an upstream target is not in it. The one-target form and its
  key are unchanged, and `produce` keeps its one dataset and its one-target `upstream`. Amends [ADR
  0009](0009-resources-and-run-task.md), whose link had two forms.
- **A source relative to its upstream target** (added 2026-12-26). A resource with `relative_to_upstream: true` states
  its `source` as a path inside its upstream target, `.` the target itself. `run_task` and `task_target` bind it to the
  target's absolute path before its reader is built. The key hashes the `source` as written, the upstream key and, as a
  part of its own, the task of the upstream target. A key hashes no task name, so two tasks over the same inputs and
  sections share one; without that part, a task pointed from the target of one to that of the other would reuse what it
  built over the first. The field is an added one (key stability, below), so no resource that leaves it out gets another
  key. Each refusal is a `ConfigError` at its dotted path: no upstream target; a `source` that is no relative path or
  holds a `..`, which the loader refuses too; a file outside the target. `Resources.section` gives a worker the bound
  section, and `build_reader` refuses the configured one. Amends [ADR 0003](0003-reader-contract-and-registry.md), [ADR
  0009](0009-resources-and-run-task.md), [ADR 0013](0013-consumer-protocol.md), [ADR 0014](0014-project-task-graph.md)
  and [ADR 0016](0016-manifest-provenance.md).
- **`task_target`.** It returns the target `run_task` publishes for the same arguments, its key the last segment,
  without running the task: the pre-build half of `run_task`, its checks, the sources' resolution and the link
  included. A fingerprinted link stats the sources at that call, so the key holds while they are unchanged. A key
  exists once every file the task reads exists: before its upstream target is published, a downstream `task_target`
  raises what `run_task` would, the reader's "source not found".
- **`rebuild`.** `run_task(..., rebuild=True)` removes an existing target, then builds it again under the same key; a
  rebuild that fails after the removal leaves no target, as `pipeline.py --force` does. It renews one target, where
  `--force` removes the requested DAG's targets, downstream first: a task reading the rebuilt target keeps its key and is
  reused over the new content unless it is rebuilt too, downstream after upstream.
- **Key stability.** A field added later to a hashed section enters its section's hash only when its value differs from
  its default (`added(default)` in `src/dare/schema.py`), never through a blanket `exclude_defaults`, which would also
  drop the default-valued fields today's hashes include and change every key. This version's additions move no key:
  `random` is a new access-mode member; the manifest's new fields and `LoggingSection.format` are hashed into no key; and
  a one-target link hashes as before. Amends [ADR 0004](0004-content-addressed-targets.md).

## Consequences

- A task over several upstream targets follows each one's key: a renewed upstream renews its readers, while the
  unchanged ones stay reused.
- `dev/tests/test_upstreams.py` pins the keys of each link form; `dev/tests/test_keys.py` keeps the earlier version's
  pinned `task_key` keys.
- The key hashes configuration and inputs, never code ([ADR 0004](0004-content-addressed-targets.md)): after a code
  change, `rebuild` renews a target.
- A moved upstream target moves its readers' keys, since their sources name it. Amended 2026-12-26: that holds for a
  source that names the target by path. A relative one leaves the target's path out of the key, so a moved target
  changes no key through it ([ADR 0014](0014-project-task-graph.md) says when the task is then reused).
- Limits of a relative source (added 2026-12-26): two targets of one task and key under two outputs roots are not
  told apart, so a task that compares them names them by path; and a reused target's manifest names its inputs where
  they were at its build, while a payload that stored a path of its input keeps it.
- Trade-offs: a failed rebuild leaves no target; a rebuilt target's readers keep their keys until rebuilt themselves.

## Alternatives

- One upstream per task: a reader of two targets would fingerprint one of them.
- Hashing the upstream targets' content: every file read in full before the run.
- A `rebuild` that removes the downstream targets too: in a graph, every task of the chain given `rebuild` does it,
  downstream after upstream.
- The relative source stated elsewhere (added 2026-12-26): an argument of `run_task` would be repeated in `task_target`,
  be unknown to the loader and need a part of its own in the key; a prefix in `source` would have DARE parse a string it
  treats as opaque; a field of `DatasetSection` would reach `produce`, which keeps its one form of key.
