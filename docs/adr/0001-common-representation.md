# ADR 0001: one common representation, a batch of NumPy columns

Status: accepted, amended by ADR 0008 and ADR 0011

## Context

Seven example formats, and any future one, must reach the same cleaning code. Each library has its own in-memory
form: h5py and NumPy files give arrays, uproot gives arrays or awkward records, and the Arrow-based readers give record
batches. The rules need vectorized column operations and cheap validation.

## Decision

Every reader produces `Batch` objects (`src/dare/contract.py`): an immutable mapping from column name to a 1-D NumPy
array, all arrays of one length and of the declared dtype, in contract order. Arrays are set read-only on entry, so any
transformation allocates new arrays through masks instead of writing into memory a library may share.

## Consequences

- One representation for every format; the rules vectorize directly on NumPy.
- Validation costs O(columns) plus one NaN scan of the non-nullable float columns.
- Conversion from Arrow is zero-copy for null-free numeric columns.
- Trade-off: NumPy has no native nulls, so only float columns may be nullable (NaN marks a missing value), and v1
  supports numeric and bool columns only. N-D, variable-length and nested values are out of scope: a reader projects
  them away or fails with a located error.

## Alternatives

- pandas DataFrames: index and dtype conversions, extra copies, one more dependency.
- `pyarrow.Table`: native nulls and zero-copy, but rules would need `pyarrow.compute` and the contract would tie the core
  to one format library.
