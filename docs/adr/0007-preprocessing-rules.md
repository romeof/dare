# ADR 0007: three rule families, output independent of the batch size

Status: accepted, amended by ADR 0012

## Context

Preprocessing must clean data that never fits in memory as a whole, so every rule must work batch by batch and give
the same result for any batch size. Rules can interact: a row may be missing, out of range and out of order at once.

## Decision

`src/dare/rules/` applies three configurable families in fixed order, rules in configuration order within a family:

1. **Missing values**, per nullable float column: `drop` the row, `fill` with a constant, or `keep` it.
2. **Range**, per int or float column: drop a row outside `[min, max]`. NaN is left to the missing-value rule (the mask
   is `(x < min) | (x > max)`, which is false for NaN). Bounds on an int column are exact ints.
3. **Ordering**, per key column: within each key, a row whose time equals the key's running maximum is a duplicate, one
   below it is out of order. One maximum per key is carried from batch to batch.

Each rule sees only the rows that survived every earlier rule: a row is attributed to the first rule that drops it, a
fill acts and counts only on surviving rows, and later rules see the filled value. A row an ordering rule drops never
raises that rule's maximum, and rows dropped by earlier rules never reach it; with several ordering rules, each keeps
its maximum over the rows that survived the rules before it. `report.json` lists rows in and out, drops per rule, fills
per column, and the first ten global row indices per rule.

## Consequences

- The output is identical for any batch size: a dropped row's time is not above the maximum, and rows dropped earlier
  never reach the ordering rule. `dev/tests/test_stages.py` checks batch sizes 1, 7, 1,000 and whole;
  `dev/tests/test_rules.py` checks the ordering rule against a per-row reference over many keys.
- State is one int64 maximum per key; times stay int64 throughout, since a float64 maximum would merge distinct
  nanosecond times.
- Trade-off: the per-batch cost includes one Python iteration per key present in the batch; negligible for a few keys,
  noticeable for millions of distinct keys per batch.

## Alternatives

- Statistical outlier flags: need global statistics (a second pass) and depend on summation order.
- A quarantine file of dropped rows: doubles the writes; the report's row indices locate them.
