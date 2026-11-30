# Preprocessing

## Purpose

Clean Reading's output with configurable rules (missing values, ranges, ordering) and report exactly what each rule did.

## Output

`<outputs.root>/preprocessing/<key>/`, published all or nothing:

- `data.parquet/`: the surviving rows, contract columns in contract order, one row group per batch, in part files of
  at most 256 row groups, as Reading writes them.
- `report.json` (keys sorted): `rows_in`, `rows_out`; `drops`, one entry per dropping rule (zero counts included);
  `fills`, one entry per filled column; `first_rows`, for every rule that dropped or filled a row, its first ten global
  input row indices.
- `manifest.json`: as for Reading, with the `preprocessing` section and Reading's key as upstream key.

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
that drops it; a fill acts and counts only on surviving rows; later rules see the filled value; and a row dropped by any
rule never raises a key's running maximum. One int64 maximum per key carries across batches, so the output is identical
for any batch size.

Before the first row, the stored schema of every part of the input is compared with the contract (metadata only). Code:
`src/dare/stages.py` (`run_preprocessing`), wired as a Luigi task in `src/dare/tasks.py`.

## Data Conditions

- The input is Reading's output for the same dataset and reading sections.
- Missing-value rules apply to nullable float columns, range rules to int and float columns, ordering rules to a key
  column of an int dtype and a time column of dtype int64; the configuration is refused otherwise.
- Range bounds are compared in the column's dtype. On an int column they must be ints inside the dtype's range, so
  comparisons are exact; on a float32 column a bound is rounded to float32 first, so `max: 0.1` keeps a stored float32
  0.1, although that value lies slightly above the decimal 0.1.
- The ordering rule sorts each batch's surviving rows by key once and then loops over the keys present in the batch:
  the cost is negligible for a few keys and grows with the number of distinct keys per batch (millions of keys per
  batch would spend most of their time in that loop).

## Parameters

| Parameter | Meaning |
|---|---|
| `preprocessing.batch_rows` | rows per batch and per output row group |
| `preprocessing.prefetch_batches` | batches read ahead by a producer thread; 0 reads in the calling thread |
| `preprocessing.missing[i].column`, `.action`, `.value` | a missing-value rule; `value` only with `action: fill` |
| `preprocessing.range[i].column`, `.min`, `.max` | a range rule |
| `preprocessing.ordering[i].key`, `.time` | an ordering rule |
| `outputs.root` | the directory holding every task output |
