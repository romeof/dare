"""What a rule family is and what the rules report: the `RuleFamily` base a family implements, the `Tally` through
which a bound rule drops and fills, the counts of one batch (`BatchCounts`) and the report over a run (`RuleReport`)."""

from abc import ABC, abstractmethod
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, ClassVar

import numpy as np
from numpy.typing import NDArray

from dare.constants import FLAT_PARTITION, REPORT_FIRST_ROWS, REPORT_PARTITIONS, RULE_ID_SEPARATOR
from dare.contract import Partition
from dare.schema import Column, Rule

if TYPE_CHECKING:  # the registry imports this module
    from dare.rules.registry import RuleSet

type Mask = NDArray[np.bool_]


class RuleFamily[R: Rule](ABC):
    """Base of a rule family, generic over its parameter model `Parameters`, registered under `name`
    (`register_rule_family`). `check` holds the family's own load-time refusals; an instance binds one rule to the
    contract's columns, casting its parameters once, and applies it batch by batch.

    `apply` gets a read-only mapping of the batch's read-only arrays (those filled by earlier rules included) and a
    read-only `keep`, the rows that survived the earlier rules: a family drops rows only through `tally.drop`, under
    one of its `drop_ids`, and fills only through `tally.fill`, in one of its `fill_columns`. Its verdict on a row
    depends on that row and the rows before it only, so its result is the same for any batch size; `start_partition`
    restarts any state kept per partition.
    """

    name: ClassVar[str]
    Parameters: type[R]  # a plain class attribute: a ClassVar cannot hold a type variable

    def __init__(self, rule: R, columns: Mapping[str, Column]) -> None:
        self.rule = rule

    @classmethod
    @abstractmethod
    def check(cls, rule: R, columns: Mapping[str, Column], path: str) -> None:
        """The family's own refusals of `rule`, its columns known and claimed (`dare.schema.check_rule`): a
        `ConfigError` at a dotted path under `path`."""

    @property
    def own_id(self) -> str:
        """The rule's report id, `<family>.<subject>`, under which its fills' first rows go."""
        return rule_id(self.name, self.rule.subject)

    @property
    def drop_ids(self) -> tuple[str, ...]:
        """The report ids the rule drops under: its own id by default."""
        return (self.own_id,)

    @property
    def fill_columns(self) -> tuple[str, ...]:
        """The columns the rule fills: none by default."""
        return ()

    def start_partition(self, label: Partition) -> None:
        """The batches of the partition `label` follow: state kept per partition restarts. Nothing by default."""
        return

    @abstractmethod
    def apply(self, arrays: Mapping[str, NDArray[Any]], keep: Mask, tally: "Tally") -> None:
        """The rule over one batch's `arrays`, its surviving rows `keep`, its drops and fills given to `tally`."""


class Tally:
    """One bound rule's work on one batch, the only way it drops rows and fills values: counted into the batch's
    `counts` (every declared drop id and fill column at zero first) with the first global rows of each id, a sorted
    union capped at `REPORT_FIRST_ROWS`; a fill's rows go under the rule's own id. Every refusal is a `ValueError`
    naming the family."""

    def __init__(
        self,
        rule: RuleFamily[Any],
        arrays: dict[str, NDArray[Any]],
        columns: Mapping[str, Column],
        keep: Mask,
        offset: int,
        counts: "BatchCounts",
    ) -> None:
        self._family = rule.name
        self._drop_ids = frozenset(rule.drop_ids)
        self._fill_columns = frozenset(rule.fill_columns)
        self._own_id = rule.own_id
        self._arrays = arrays
        self._columns = columns
        self._keep = keep
        self._offset = offset
        self._counts = counts
        self._filled: dict[str, Mask] = {}
        self.dropped = np.zeros(keep.size, dtype=np.bool_)
        self.first_drop: tuple[int, str] | None = None  # the smallest row of the batch dropped, and its id
        for drop_id in rule.drop_ids:
            counts.drops.setdefault(drop_id, 0)
        for column in rule.fill_columns:
            counts.fills.setdefault(column, 0)

    def drop(self, drop_id: str, hit: Mask) -> None:
        """The rows `hit`, among the surviving ones and none this rule dropped or filled already, dropped under
        `drop_id`, one of the rule's `drop_ids`."""
        self._check_hit(hit)
        if drop_id not in self._drop_ids:
            raise ValueError(f"rule family {self._family!r} drops under {drop_id!r}, which it does not declare")
        if (hit & self.dropped).any() or any((hit & filled).any() for filled in self._filled.values()):
            raise ValueError(f"rule family {self._family!r} drops a row it already dropped or filled")
        self.dropped |= hit
        rows = np.flatnonzero(hit)
        if rows.size and (self.first_drop is None or rows[0] < self.first_drop[0]):
            self.first_drop = (int(rows[0]), drop_id)
        self._count(self._counts.drops, drop_id, drop_id, rows)

    def fill(self, column: str, hit: Mask, values: Any) -> None:
        """`column`, one of the rule's `fill_columns`, filled with `values` at the rows `hit`, among the surviving ones
        and none this rule dropped or filled in `column` already. `values` is a scalar or a 1-D array of the batch's
        length; the filled column keeps its dtype and, a non-nullable float column, holds no NaN at a filled row. It is
        stored read-only, and later rules read it."""
        self._check_hit(hit)
        if column not in self._fill_columns:
            raise ValueError(f"rule family {self._family!r} fills column {column!r}, which it does not declare")
        if (hit & self.dropped).any():
            raise ValueError(f"rule family {self._family!r} fills a row it dropped")
        filled = self._filled.get(column)
        if filled is not None and (hit & filled).any():
            raise ValueError(f"rule family {self._family!r} fills a row of column {column!r} twice")
        if np.ndim(values) != 0 and np.shape(values) != hit.shape:
            raise ValueError(
                f"rule family {self._family!r} fills {column!r} with values that are neither a scalar nor 1-D of the "
                f"batch's {hit.size} rows"
            )
        result = np.where(hit, values, self._arrays[column])
        contract = self._columns[column]
        if result.dtype != contract.numpy_dtype:
            raise ValueError(
                f"rule family {self._family!r} fills {column!r} as {result.dtype}, not its dtype {contract.dtype}"
            )
        if contract.numpy_dtype.kind == "f" and not contract.nullable and np.isnan(result[hit]).any():
            raise ValueError(f"rule family {self._family!r} fills a NaN into the non-nullable column {column!r}")
        result.flags.writeable = False
        self._arrays[column] = result
        self._filled[column] = hit.copy() if filled is None else filled | hit
        self._count(self._counts.fills, column, self._own_id, np.flatnonzero(hit))

    def _check_hit(self, hit: Mask) -> None:
        if not isinstance(hit, np.ndarray) or hit.dtype != np.bool_ or hit.shape != self._keep.shape:
            raise ValueError(
                f"rule family {self._family!r}: a hit is a 1-D bool array of the batch's {self._keep.size} rows"
            )
        if (hit & ~self._keep).any():
            raise ValueError(f"rule family {self._family!r} hits a row an earlier rule dropped")

    def _count(self, totals: dict[str, int], name: str, rows_id: str, rows: NDArray[np.intp]) -> None:
        totals[name] += rows.size
        if rows.size:
            first = (self._offset + rows[:REPORT_FIRST_ROWS]).tolist()
            merged = {*self._counts.first_rows.get(rows_id, ()), *first}
            self._counts.first_rows[rows_id] = sorted(merged)[:REPORT_FIRST_ROWS]


@dataclass
class BatchCounts:
    """What the rules did to one batch of the partition `partition`: drops per rule id, fills per column, the first
    global rows per rule id."""

    rows_in: int
    rows_out: int = 0
    drops: dict[str, int] = field(default_factory=dict)
    fills: dict[str, int] = field(default_factory=dict)
    first_rows: dict[str, list[int]] = field(default_factory=dict)
    partition: Partition = FLAT_PARTITION


class RuleReport:
    """The totals over every batch, as written to the report: zero counts included, first rows capped per rule; with
    `labels`, the listed partitions, also each partition's counts, every label seeded at zero."""

    def __init__(self, rules: "RuleSet", labels: Sequence[Partition] | None = None) -> None:
        self._totals = _Totals(rules.drop_ids, rules.fill_columns)
        self._partitions = (
            None if labels is None else {label: _Totals(rules.drop_ids, rules.fill_columns) for label in labels}
        )
        self._first_rows: dict[str, list[int]] = {}

    @property
    def rows_out(self) -> int:
        return self._totals.rows_out

    def add(self, counts: BatchCounts) -> None:
        self._totals.add(counts)
        if self._partitions is not None:
            self._partitions[counts.partition].add(counts)
        for rule, rows in counts.first_rows.items():
            kept = self._first_rows.setdefault(rule, [])
            kept.extend(rows[: REPORT_FIRST_ROWS - len(kept)])

    def as_dict(self) -> dict[str, Any]:
        """The five keys of every report; with labels, and more than one listed, `partitions` beside them, each
        label's counts keyed by label (a report over one partition, or none, keeps the five keys)."""
        report = {**self._totals.as_dict(), "first_rows": {rule: list(rows) for rule, rows in self._first_rows.items()}}
        if self._partitions is not None and len(self._partitions) > 1:
            report[REPORT_PARTITIONS] = {label: totals.as_dict() for label, totals in self._partitions.items()}
        return report


class _Totals:
    """Rows in and out, drops per rule id and fills per column, every id and column seeded at zero: the report's totals
    and each partition's entry."""

    def __init__(self, drop_ids: Sequence[str], fill_columns: Sequence[str]) -> None:
        self.rows_in = 0
        self.rows_out = 0
        self._drops = dict.fromkeys(drop_ids, 0)
        self._fills = dict.fromkeys(fill_columns, 0)

    def add(self, counts: BatchCounts) -> None:
        self.rows_in += counts.rows_in
        self.rows_out += counts.rows_out
        for rule, dropped in counts.drops.items():
            self._drops[rule] += dropped
        for column, filled in counts.fills.items():
            self._fills[column] += filled

    def as_dict(self) -> dict[str, Any]:
        return {
            "rows_in": self.rows_in,
            "rows_out": self.rows_out,
            "drops": dict(self._drops),
            "fills": dict(self._fills),
        }


def rule_id(*parts: str) -> str:
    """A rule's report id, e.g. `range.temperature` or `ordering.sensor_id.duplicate`."""
    return RULE_ID_SEPARATOR.join(parts)
