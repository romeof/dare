# ADR 0002: the data contract is declared in configuration and checked at the boundary

Status: accepted, amended by ADR 0008, ADR 0010 and ADR 0011

## Context

A file can store another dtype than expected, miss a column, carry an extra one, or hold missing values where none are
allowed. Detecting this late, inside a rule, produces wrong results or confusing errors.

## Decision

The contract is a list of columns in the workflow configuration (`dataset.columns`): name, dtype, role (time, key,
value), nullable flag and unit, validated by Pydantic (`src/dare/schema.py`). `validate_batch`
(`src/dare/contract.py`) checks every batch a reader yields: exact column set and order, 1-D arrays of equal length,
dtype equality, and no NaN in a non-nullable float column. Each violation raises `ContractError` with a located message
(`source=… batch=k rows=a-b column=c: …`). Text formats parse straight into the declared types; a binary file storing
another type is an error, never a silent cast, unless its reader declares an integer widening to the contract's dtype,
which the manifest records ([ADR 0008](0008-partitions-and-the-library-seam.md)). Amended 2026-12-26: a reader may also
declare a conversion, a cast of any column that can change a value, which the manifest records too; DARE sees the
converted arrays only, so a cast its reader does not declare stays unrecorded. Preprocessing checks the stored
schema of its input once, from metadata, before reading any row; an input target without its manifest or parts fails as
a located error.

## Consequences

- One source of truth: the Arrow schema of the intermediate and every reader's projection derive from the same models.
- Downstream code trusts a validated `Batch` and carries no defensive checks.
- Trade-off: a dataset whose dtypes vary between files cannot be read without converting it first, unless its reader
  declares an integer widening. Amended 2026-12-26: or a conversion.

## Alternatives

- pandera: targets pandas DataFrames and brings pandas.
- An Arrow schema as the contract: ties the declaration to one library and cannot express roles or units.
