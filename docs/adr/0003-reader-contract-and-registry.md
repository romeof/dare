# ADR 0003: one reader contract, readers registered by name

Status: accepted, amended by ADR 0008, ADR 0010 and ADR 0015

## Context

The workflow must read any format, and the seven examples must not shape the abstraction: no file suffix, no
single-file layout, no hierarchical keys, no tree branches, no flat-table shape may be assumed by the core.

## Decision

`Reader` (`src/dare/readers/base.py`) receives an opaque `source` string, its options validated by the reader's own
Pydantic model, the contract columns and the batch size. A flat reader implements two hooks: `_find`, the files the
source names, and `_iter_raw`, the stored units one at a time; a `PartitionedReader` implements `_partitions` and
`_iter_partition` in place of `_iter_raw` ([ADR 0008](0008-partitions-and-the-library-seam.md)), four hooks in all. The
final methods `resolve` (the files in natural name order, a located error when there are none), `batches` (conversion,
the data contract, located wrapping of the library's own exception classes), `partitions` and `read_partition`, and the
internal `_listed` and `_validated`, cannot be bypassed. A class decorator registers each reader under its `name` and
refuses at import a duplicate name, a broad exception list, or an override of a final method, which `typing.final` alone
would leave to the type checker (`src/dare/readers/registry.py`). The registry names each built-in reader's module and
imports it when `build_reader` first needs it, so importing `dare.readers` loads no format library; the unknown-reader
error lists every built-in name from that table, loaded or not; a plugin registers itself by importing its module; a
registration under a built-in's name from any other module is refused, loaded or not. The configuration names its reader
explicitly (`dataset.reader`); `build_reader` is the one place a configured reader is made, while DARE's reader of its
own targets is built by `src/dare/storage.py`. `SingleFileReader` is an opt-in base for one-file formats; the NPY reader
reads a directory of files. Amended 2026-12-26: `source` stays opaque to DARE, save one a resource states relative to
its upstream target ([ADR 0015](0015-project-task-keys.md)): DARE reads that one as a path, checks it and hands the
reader the absolute one, so a format whose source is no path cannot use it.

## Consequences

- A new format is one module, one registry line and its test; the workflow, the contract and Preprocessing stay
  unchanged. `dev/tests/test_plugin.py` proves it with a reader for a format that exists only in the test.
- A format library missing from the environment fails at the first `build_reader` of its reader, as that library's
  `ImportError`, not when `dare.readers` is imported; under `uv run --locked` every library is installed.
- Failures are located the same way for every format, and DARE's own errors are never mistaken for library errors.
- Trade-off: the configuration must name its reader, even where a suffix would have been unambiguous.

## Alternatives

- Suffix detection: a directory or a glob has no suffix, and `.h5` alone does not say which layout to expect.
- Entry-point plugins: no third-party ecosystem needs them yet; they can be added later without changing the contract.
