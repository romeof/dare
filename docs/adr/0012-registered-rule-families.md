# ADR 0012: registered rule families, failing rules and rules over several columns

Status: accepted

## Context

[ADR 0007](0007-preprocessing-rules.md)'s three families were fixed in code and cleaned DARE's own Preprocessing only.
A project's task needs DARE's rules on its stream and rules of its own, such as several columns stuck at one value;
some data must stop the run rather than lose rows; and a source of partitions without a key column needs an ordering
rule per partition.

## Decision

- **A registry of families.** A family subclasses `RuleFamily[R]`, `R` its parameter model `Parameters` (a `Rule`, a
  `ColumnRule` for a rule over columns), and registers under its `name` with `@register_rule_family` when its module is
  imported; DARE's `missing`, `range` and `ordering` register the same way. A name that is empty, holds `.` or `+` or is
  registered already, a `Parameters` that is no `Rule`, and a family or `Parameters` left abstract are each a
  `ValueError` at that import. Amends [ADR 0007](0007-preprocessing-rules.md): Preprocessing keeps its three families in their fixed order.
- **Rules on a project's stream.** A streamed resource's `rules` is a list of mappings, each naming its family under
  `family` beside the family's parameters, applied in list order, each rule seeing only the rows the earlier ones kept.
  Each rule is checked at load and again in `run_task`: its family registered, its parameters valid, its columns known
  and listed once, one rule of a family per column (per key or keyless time for ordering), and no report id given by
  two rules.
- **The family contract.** `check` holds the family's own load-time refusals; `apply(arrays, keep, tally)` gets
  read-only arrays and a read-only `keep`, the rows earlier rules kept, and drops only through `tally.drop` under one
  of its `drop_ids`, fills only through `tally.fill` in one of its `fill_columns`. `Tally` refuses every breach with a
  `ValueError` naming the family. A family's verdict on a row depends on that row and the rows before it only, and
  `start_partition(label)` restarts the state it keeps per partition.
- **`on_violation`.** A rule drops the rows it refuses (`drop`, the default) or fails the run at the first of them
  (`fail`), a `RuleError` located at the partition, its batch within it and the row: the row a row-by-row pass refuses
  first, for any batch size. Only a dropping missing-value rule can fail.
- **Rules over several columns.** A column rule takes `column` or a non-empty `columns` list without repeats, exactly
  one of the two; its report id joins the columns' names.
- **Open int sides.** On an int column a range bound is an exact int within the dtype, or the open side `-.inf` as
  `min` or `.inf` as `max`, which every value passes.
- **Keyless ordering.** An ordering rule without `key` keeps one running maximum per partition, restarted at each, over
  a time column of role time and any int dtype; a keyed rule keeps an int64 time and carries each key's maximum across
  partitions.

## Consequences

- A project's family is one class and one registration, reported in `report.json` beside DARE's
  ([`docs/adding-a-rule-family.md`](../adding-a-rule-family.md)).
- The output stays the same for any batch size, by the family contract: `dev/tests/test_families.py` runs keyless
  ordering per partition, a failing rule's location and NaT times at two batch sizes each.
- Existing keys are unchanged: `on_violation` and `columns` enter a rule's hash only when they differ from their
  defaults ([ADR 0015](0015-project-task-keys.md), key stability).
- Trade-offs: a family keeps its own state correct across batches and partitions; a family whose module the loader
  never imports is unknown at load; a rule that needs a global statistic stays out of scope.

## Alternatives

- Rules as plain callables: no parameter model to check at load, and no declared ids or columns for `Tally` to enforce.
- Entry-point plugins: registration at import serves a project, as for readers ([ADR
  0003](0003-reader-contract-and-registry.md)).
- A failing rule that fails at the end of the stream: the first refused row would have to be found again.
