# Preprocessing

## Purpose

Clean Reading's output with configurable rules (missing values, ranges, ordering) and report exactly what each rule did.

## Output

`<outputs.root>/preprocessing/<key>/`, published all or nothing:

- `data.parquet/`: the surviving rows, contract columns in contract order, one row group per batch, in part files of
  at most 256 row groups, as Reading writes them.
- `index.json`, for an input of more than one partition: every label with its surviving rows, as Reading writes it.
- `report.json` (keys sorted): `rows_in`, `rows_out`; `drops`, one entry per dropping rule (zero counts included);
  `fills`, one entry per fill rule's column (zero counts included); a keep rule adds no entry; `first_rows`, for every
  rule that dropped or filled a row, its first ten global input row indices.
- `manifest.json`: as for Reading, with the `preprocessing` section and Reading's key as upstream key; its partitions
  are its input's, and it declares no widening.

The key hashes Reading's key and the `preprocessing` section, so a changed rule reruns Preprocessing only.

## Logic

Rules apply family by family, in configuration order within a family (`src/dare/rules.py`):

1. **Missing values** (`preprocessing.missing`): per nullable float column, `drop` the rows holding NaN, `fill` them
   with a constant (cast to the column dtype), or `keep` them.
2. **Range** (`preprocessing.range`): drop a row whose value lies outside `[min, max]`. NaN is left to the missing-value
   rule.
3. **Ordering** (`preprocessing.ordering`): per key, a row whose time equals the key's running maximum is a duplicate
   (`ordering.<key>.duplicate`); one below it is out of order (`ordering.<key>.out_of_order`). A key's first row is
   never compared.

Rule interplay: each rule sees only the rows that survived every earlier rule. A row is attributed to the first rule
that drops it; a fill acts and counts only on surviving rows; later rules see the filled value. A row an ordering rule
drops never raises that rule's maximum, and rows dropped by earlier rules never reach it; with several ordering rules,
each keeps its maximum over the rows that survived the rules before it. One int64 maximum per key carries across
batches, so the output is identical for any batch size.

Before the first row, the stored schema of every part of the input is compared with the contract (metadata only); an
input target without its manifest or parts fails as a located error. The input is read partition by partition through
DARE's target reader, which checks its `index.json` against its manifest ([`docs/partitions.md`](../partitions.md)).
Code: `src/dare/stages.py` (`run_preprocessing`), wired as a Luigi task in `src/dare/tasks.py`.

## Data Conditions

- The input is Reading's output for the same dataset and reading sections.
- A partitioned input keeps its partitions: each is cleaned in stream order and written with its label, one emptied
  by the rules included. The rules apply across partitions as across batches: the ordering rule's maximum per key is
  not reset at a partition boundary.
- An index that does not match its manifest (its shape, its labels or its total rows), or a manifest of several
  partitions without an index, is a located `TargetError`; a partition boundary inside a row group is a
  `ContractError` naming the part.
- A manifest that is not DARE's JSON (unparseable, not an object, or with missing or unknown keys) is a located
  `TargetError` naming the file: the input's fails this task; a skipped target's is the run summary's one error line.
- Refused at startup, each as a located configuration error:
  - a rule naming an unknown column, or a second rule of one family on one column (on one key, for ordering);
  - a missing-value rule on a column that is not a nullable float column; `fill` without a value, or with a value not
    finite in the column dtype; a value on `drop` or `keep`;
  - a range rule on a column that is neither int nor float; a NaN bound; a min above its max; on an int column, a float
    bound or one outside the dtype's range; on a float column, a finite bound beyond the dtype's range;
  - an ordering rule whose key is not an int column of role key, or whose time is not an int64 column of role time.
- Range bounds are compared in the column's dtype. On an int column they must be ints inside the dtype's range, so
  comparisons are exact; on a float32 column a bound is rounded to float32 first, so `max: 0.1` keeps a stored float32
  0.1, although that value lies slightly above the decimal 0.1. On a float column, a finite bound beyond the dtype's
  range is refused, and `.inf` or `-.inf` leaves a side open, so a stored infinity passes only an open side.
- The ordering rule sorts each batch's surviving rows by key once and then loops over the keys present in the batch:
  the cost is negligible for a few keys and grows with the number of distinct keys per batch (millions of keys per
  batch would spend most of their time in that loop). Measured with the shipped rules on seeded 65,536-row batches
  (median of 20 batches, on the machine of `docs/performance.md`), applying them takes 2.77 ms per batch at 4 distinct
  keys, 5.15 ms at 100, 13.50 ms at 1,000, 90.72 ms at 10,000 and 541.93 ms at 65,536 (every row its own key). The
  rule keeps the largest time of every key it has seen, across batches: 98 bytes per key (93.4 MiB per million keys,
  measured by `tracemalloc`).

## Parameters

Every key is validated at startup; an unknown key is refused.

| Parameter | Meaning | Type | Default | Allowed |
|---|---|---|---|---|
| `preprocessing.batch_rows` | rows per batch and per output row group | int | required | above 0 |
| `preprocessing.prefetch_batches` | batches read ahead by a producer thread; 0 reads in the calling thread | int | required | 0 or more |
| `preprocessing.missing[i].column` | a missing-value rule's column | string | required | a nullable float column |
| `preprocessing.missing[i].action` | what the rule does with a NaN | string | required | `drop`, `fill`, `keep` |
| `preprocessing.missing[i].value` | the fill value, cast to the column dtype | int or float | none | required with `fill` only; finite in the column dtype |
| `preprocessing.range[i].column` | a range rule's column | string | required | an int or float column |
| `preprocessing.range[i].min`, `.max` | the inclusive bounds | int or float | required | min ≤ max, no NaN; an int column: ints within its dtype; a float column: within its dtype, or `.inf`, `-.inf` |
| `preprocessing.ordering[i].key` | an ordering rule's key column | string | required | an int column of role key |
| `preprocessing.ordering[i].time` | its time column | string | required | an int64 column of role time |
| `outputs.root` | the directory holding every task output | string | required | a path |

Each rule family (`missing`, `range`, `ordering`) is a list, empty by default, with at most one rule per column (per
key, for `ordering`).
