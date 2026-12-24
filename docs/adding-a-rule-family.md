# Adding a rule family

A rule family is one class and one registration in a project's module; DARE checks its rules at load, applies them to
a `run_task` stream beside its own and reports what they did. This walkthrough builds on the registry section of
[`library.md`](library.md#rules-on-a-project-task), as [`adding-a-format.md`](adding-a-format.md) does for a reader,
and follows the sample's `flatline` family in `dev/tests/basins.py`: it drops a row whose listed columns all hold one
value, a stuck sensor. `dev/tests/test_resources.py` runs it; each block below is an excerpt of that module, which
`dev/tests/test_guides.py` checks.

## The parameters

A family's parameters are a `Rule`, a frozen model DARE validates at load. A rule over columns derives from
`ColumnRule`, which supplies `column` or `columns` (exactly one of the two), `names` (the columns in order), `subject`
(their names joined by `+`, the part of the report ids that names what the rule watches) and `on_violation` (`drop`, the
default, or `fail`). The flatline rule needs nothing more:

```python
class FlatlineRule(ColumnRule):
    """A row whose columns all hold one value: a stuck sensor."""
```

A rule enters its task's key as the configuration writes it, so a parameter the family gains later moves no earlier
key ([ADR 0015](adr/0015-project-task-keys.md), key stability).

## The family and its registration

The family subclasses `RuleFamily[R]`, `R` its parameter model, and registers under its `name` with
`@register_rule_family` when its module is imported:

```python
@register_rule_family
class FlatlineFamily(RuleFamily[FlatlineRule]):
    """Drops a row whose listed columns all hold one value, under `flatline.<columns>`."""

    name = "flatline"
    Parameters = FlatlineRule
```

A family exists once its module is imported, so a project imports that module before the configuration naming the
family is loaded. Registration refuses, each as a `ValueError` at that import: a name that is empty, holds `.` or `+` or
is registered already; a `Parameters` that is no `Rule`; and a family or `Parameters` left abstract.

## The load-time check

DARE first checks what every rule shares: the family registered, the parameters valid, the columns known and listed
once, one rule of a family per column, and no report id given by two rules. The classmethod `check` then holds the
family's own refusals, each a `ConfigError` at a dotted path under `path`:

```python
    @classmethod
    def check(cls, rule: FlatlineRule, columns: Mapping[str, Column], path: str) -> None:
        if len(rule.names) < 2:
            raise ConfigError(path, "a flatline rule compares two or more columns")
```

The rule is checked at load and again in `run_task`, so a root built in code is refused the same way.

## Applying the rule

`apply` gets one batch: a read-only mapping of its read-only arrays, those filled by earlier rules included, and a
read-only `keep`, the rows the earlier rules kept. It drops rows only through `tally.drop`, under one of its `drop_ids`
(its own id, `flatline.<columns>`, by default):

```python
    def apply(self, arrays: Mapping[str, NDArray[Any]], keep: Mask, tally: Tally) -> None:
        first, *others = (arrays[name] for name in self.rule.names)
        tally.drop(self.own_id, keep & np.logical_and.reduce([other == first for other in others]))
```

The hit is masked by `keep`, since `Tally` refuses a hit on a row an earlier rule dropped, as it refuses a hit that is
not a 1-D bool array of the batch's length, an undeclared id, and a second drop of one row. The verdict on a row
depends on that row alone, so the result is the same for any batch size; a family whose verdict depends on earlier rows
keeps that state itself and restarts it per partition in `start_partition(label)`. A family that fills declares its
`fill_columns` and calls `tally.fill(column, hit, values)`, which keeps the column's dtype and its contract.

## Configuring it

A streamed resource's `rules` names the family under `family` beside its parameters; the rules apply in list order:

```yaml
rules:
  - {family: flatline, columns: [low, high]}
  - {family: ordering, time: day}
```

With `on_violation: fail`, DARE fails the run at the first row the rule would drop, a `RuleError` located at the
partition, its batch within it and the row; the family drops as usual. The report counts the rule's drops under
`flatline.low+high` and lists the first ten global rows ([`library.md`](library.md#the-report)).
