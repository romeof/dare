# ADR 0004: content-addressed targets, published atomically

Status: accepted, amended by ADR 0008, ADR 0009, ADR 0015 and ADR 0016

## Context

Luigi skips a task whose target exists. With fixed target paths a changed input or setting would silently reuse a
stale output; cleaning every target before each build avoids that but disables Luigi's completeness model, so every run
recomputes everything. Luigi's own temporary-path helper leaves its file behind when a task fails.

## Decision

- `Preprocessing.requires()` returns `Reading` (`src/dare/tasks.py`). Each task writes a directory
  `<outputs.root>/<task>/<key>/` (`src/dare/keys.py`).
- Reading's key hashes the dataset and reading sections and an input fingerprint: every resolved file's absolute path,
  size and modification time. Preprocessing's key hashes Reading's key and its own section. Outputs and logging
  settings are outside every key.
- Every target is built in a temporary sibling and published by one `os.replace` (`src/dare/atomic.py`): an exception
  leaves neither the target nor the temporary directory; a killed process leaves `<target>.tmp-<pid>`, which the next
  build or removal of that target removes once no process with that id runs; a leftover that cannot be removed fails
  that build with the OS error naming it. On Windows a rename refused while the target does not exist is retried a few
  times within about a second, since a scanner may hold a fresh directory briefly.
- The intermediate between the tasks is a directory of Zstandard-compressed Parquet part files of at most 256 row
  groups, one row group per batch, read back through DARE's own target reader, partition by partition, converted as the
  registered `parquet` reader converts ([ADR 0008](0008-partitions-and-the-library-seam.md)). One module names it
  (`src/dare/storage.py`). The parts are dictionary-free, integers delta-encoded, floats byte-stream-split and bools
  plain, since near-unique values do not compress through a dictionary; every page carries a checksum that the reader
  verifies, since a value damaged in these encodings would otherwise decode silently wrong, which
  `dev/tests/test_storage.py` pins.
- `pipeline.py --force` removes the requested tasks' targets, downstream first, each moved aside in one step and then
  deleted, so a failed removal never leaves a partial target.
- Each build starts from fresh task instances: Luigi caches instances per process, and a memoized key could otherwise
  outlive a changed input.

## Consequences

- Changing a preprocessing rule reruns Preprocessing only; an identical rerun runs nothing; a change of an input's
  path, size or modification time, or of a setting, never reads a stale output. An edit that keeps an input's size and
  modification time keeps its key, so its output is reused until `pipeline.py --force`.
- Every output carries a `manifest.json`: sections and their hashes, inputs with sha256, git commit and dirty flag,
  versions, row counts and timings, the partitions and the declared widenings.
- One run per outputs root: two runs sharing a root may build the same key at once; the one that publishes second fails
  with a located `TargetError`, and its summary reports only its own work. Two runs that sweep one leftover at once may
  also fail with a raw `FileNotFoundError`. The sweep asks this machine's processes only: on an outputs root shared
  across machines or containers, it may remove a live build's temporary directory.
- Trade-offs: old keys accumulate on disk until removed by hand. The fingerprint uses absolute paths and modification
  times, so moving the checkout or touching the input recomputes even when the bytes are unchanged; hashing the
  content instead would read every input in full before every run. Keys ignore the code version: after a code change
  that alters outputs, existing outputs are reused until `pipeline.py --force` recomputes them (each manifest records
  the git commit and the versions behind its output); hashing the code version instead would recompute everything
  after any commit, a documentation change included.

## Alternatives

- Fixed targets cleaned before each build: correct, but nothing is ever reused.
- A writer registry choosing the intermediate format by configuration: one more abstraction for a store the pipeline
  owns and the user never reads directly.
