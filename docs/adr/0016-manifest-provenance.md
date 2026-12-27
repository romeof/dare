# ADR 0016: the manifest: `built`, a project's provenance and `output`

Status: accepted, amended by ADR 0008 and ADR 0015

## Context

`produce` and `run_task` returned a manifest whether they built the target or found it, so a caller could not tell the
two apart. Every manifest recorded DARE's own git state and versions, never those of the project whose code wrote the
payload. A reused target's manifest named where the target was built, wrong once its outputs root moved.

## Decision

- **`built`.** `Manifest.built` is `True` when the call built the target and `False` when it found it. The field is
  transient: excluded from equality, never written to `manifest.json`, read back as `False`, so
  `read_manifest(target) == manifest` holds and so does a project's `run_task(...) == manifest`.
- **The project's provenance.** `run_task` takes `code`, a directory of the project's repository, resolved at the call,
  and `packages`, distribution names. Both are checked on every call, before any source is resolved: a `code` that is
  no directory, or a package not installed, is a `ProvenanceError`. When the target is built, the manifest records
  `project`: `git`, the commit and dirty flag of `code`'s repository (`null` outside one, as for DARE's own), when
  `code` is given, and `versions`, each named package's version, when packages are named.
- **`output`.** A built target's manifest records its absolute path in the platform's native form; a reused target's
  manifest, as `produce` and `run_task` return it and as the summary lines print it, names where the target is now,
  while the file keeps the path it was written with.
- **Added fields left out while empty.** `resources`, `upstream_keys`, `project` and `upstream_tasks` are written only
  when set, and `built` never, so a manifest of `produce` or of DARE's own tasks keeps its 17 keys. Every new field has
  a default: a manifest written by an earlier version loads. Amends [ADR 0004](0004-content-addressed-targets.md).
  Amended 2026-12-25: `upstream_tasks` records, for a task run through `run_task`, the task of each upstream target by
  the resource read from it, every resource of the bundle under one upstream target and each named resource under a
  mapping; it enters no key, and `produce` and DARE's own tasks, which name no resource, write none. Amended 2026-12-26:
  it enters the key for a resource whose `source` is relative to its upstream target, and for no other ([ADR
  0015](0015-project-task-keys.md)). `converted`, the columns the task's reader declares converted ([ADR
  0008](0008-partitions-and-the-library-seam.md)), joins the added fields, so a manifest of `produce` or of DARE's own
  tasks keeps its 17 keys unless that reader declares a conversion.

## Consequences

- The project's git state is read at build, after the stream, beside DARE's own: a git failure then discards the staged
  payload, as DARE's own does, and a reused target runs no git.
- `git status --porcelain` counts untracked files, so an outputs root inside the project's repository must be ignored
  by it, else DARE's staging directory and earlier targets read as dirty.
- `code` and `packages` are recorded only when the target is built: a reused target keeps its build's provenance, and
  `rebuild` records anew.
- A hand-written manifest holding `built` is returned with that value by a direct `read_manifest` only; `produce` and
  `run_task` reset it on reuse.
- Compatibility stays one way, as for [ADR 0008](0008-partitions-and-the-library-seam.md)'s fields: an earlier DARE
  refuses a manifest holding a new field ("not a manifest") while it finds the target complete under the same key.
  Amended 2026-12-25: a DARE before `upstream_tasks` refuses the manifest of every task that reads an upstream target
  through `run_task`, the manifests that hold it. Amended 2026-12-26: a DARE before `converted` refuses a manifest that
  lists it, and loads one where only a resource's record does.

## Alternatives

- A `Manifest` subclass for a built result: dataclass equality compares classes, so a built manifest would differ from
  the one read back.
- A result pair of manifest and flag: every `run_task(...) == manifest` comparison would break.
- The project's state read at the call: every reused target would run git, and the state recorded would precede the
  stream.
