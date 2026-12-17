# ADR 0003: one reader contract, readers registered by name

Status: accepted

## Context

The workflow must read any format, and the seven examples must not shape the abstraction: no file suffix, no
single-file layout, no hierarchical keys, no tree branches, no flat-table shape may be assumed by the core.

## Decision

`Reader` (`src/dare/readers/base.py`) receives an opaque `source` string, its options validated by the reader's own
Pydantic model, the contract columns and the batch size. A subclass implements two hooks: `_find`, the files the source
names, and `_iter_raw`, the stored units one at a time. The final methods `resolve` (the files in natural name order, a
located error when there are none) and `batches` (conversion, the data contract, located wrapping of the library's own
exception classes) cannot be bypassed. A class decorator registers each reader under its `name` and refuses at import a
duplicate name, a broad exception list, or an override of a final method, which `typing.final` alone would leave to the
type checker (`src/dare/readers/registry.py`). The registry names each built-in reader's module and imports it when
`build_reader` first needs it, so importing `dare.readers` loads no format library; the unknown-reader error lists every
built-in name from that table, loaded or not; a plugin registers itself by importing its module; a registration under a
built-in's name from any other module is refused, loaded or not. The configuration names its reader explicitly
(`dataset.reader`); `build_reader` is the one place a reader is made. `SingleFileReader` is an opt-in base for
one-file formats; the NPY reader reads a directory of files.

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
