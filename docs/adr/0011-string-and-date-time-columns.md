# ADR 0011: string and date-time columns on a project's path

Status: accepted

## Context

[ADR 0001](0001-common-representation.md) limited the representation to numeric and bool columns. A project's source
also holds names, codes and dates. NumPy's variable-width string dtype (`StringDType`) passes the contract's
validation, selection, concatenation and re-batching with its dtype intact, while the Arrow-based readers cannot carry
it (their conversion gives Python objects) and DARE's intermediate stores fixed-width columns.

## Decision

- **A `string` dtype on a project's path.** A column of dtype `string` holds NumPy's variable-width strings: a
  project's reader yields them and its task streams them, and `validate_batch` refuses fixed-width text (`<U`) and
  Python objects in such a column. Amends [ADR 0001](0001-common-representation.md): the representation stands, and a
  column may hold variable-width strings.
- **DARE's own tasks store fixed-width columns only.** A `Workflow` refuses a string column ("dare's own tasks store
  fixed-width columns only: a string column needs a project task"), and every built-in reader declares the fixed-width
  dtypes in `DTYPES`, so `build_reader` refuses a string column at its path ("reader 'parquet' does not read string
  columns; it reads bool, float32, float64, int32, int64"). Amends [ADR 0002](0002-data-contract.md): the contract's
  dtypes gain `string`, refused at load wherever the reader or the task cannot carry it.
- **Date-times as int64.** A date-time travels as an int64 column whose `unit` names its epoch unit (`ns`, `s`, `D`):
  the reader converts with `datetime_counts` and the consumer back with `datetimes`. Days and nanoseconds round-trip
  exactly through int64, NaT included (measured).
- **Conversions that refuse** (added 2026-12-25, in place of bare `astype` calls). `datetime_counts` refuses an array
  of another unit or dtype instead of rescaling it, and a masked entry, since re-batching drops the mask and leaves the
  value under it; `datetimes` refuses counts that are not int64. Both refuse a column whose `unit` is none of NumPy's
  epoch codes, with or without a leading multiple (`10ms`), and take a code at its word: a unit `m` meant as metres
  converts as minutes. `strings`, a reader's conversion of its text, refuses a missing value, whatever marks it (`None`,
  NaN, a string dtype's sentinel or a mask), and any item that is not text: a cast would let either through as text.
  Text NumPy cannot store, such as a lone surrogate, it refuses at its row, which NumPy's own error does not name.

## Consequences

- NaT reaches the rules as the int64 minimum, the earliest time: an ordering rule keeps it on a row it never compares
  (a key's first row or, keyless, a partition's first), counts it a duplicate after only NaT and out of order after a
  valid time; a range `min` above the minimum drops it, and `-.inf` keeps it. A project drops missing times in its
  reader, or in a registered family listed first.
- Existing keys are unchanged: the dtype enumeration gains a member, and a contract without a string column dumps and
  hashes as before.
- Trade-offs: no string reaches DARE's intermediate or a built-in reader, and no dtype holds a date-time, an int64 and a
  unit carrying it instead.

## Alternatives

- Strings in the intermediate and the built-in readers: each Arrow-based reader and the store would need a conversion
  of their own.
- Object arrays: no dtype to check, and every rule would iterate Python objects.
- A `datetime64` dtype: every rule and the store would need a second time type, where int64 already carries times
  exactly.
