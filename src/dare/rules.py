"""The preprocessing rules: missing values, ranges and ordering, applied batch by batch through boolean masks.

Families apply in fixed order (missing, range, ordering), rules in config order within a family. Each rule sees only
the rows that survived every earlier rule: a row is attributed to the first rule that drops it, a fill acts (and
counts) only on surviving rows, and later rules see the filled value. The ordering rule keeps one running time maximum
per key across batches; a row it drops never raises that maximum (its time is not above it), and rows dropped by an
earlier rule never reach it, so the output is the same for any batch size.
"""

from dataclasses import dataclass, field
from typing import Any

import numpy as np
from numpy.typing import NDArray

from dare.constants import (
    ORDERING_DUPLICATE,
    ORDERING_OUT_OF_ORDER,
    REPORT_FIRST_ROWS,
    RULE_ID_SEPARATOR,
    RULE_MISSING,
    RULE_ORDERING,
    RULE_RANGE,
)
from dare.contract import Batch
from dare.schema import Column, MissingAction, PreprocessingSection

type Mask = NDArray[np.bool_]


@dataclass
class BatchCounts:
    """What the rules did to one batch: drops per rule id, fills per column, the first global rows per rule id."""

    rows_in: int
    rows_out: int = 0
    drops: dict[str, int] = field(default_factory=dict)
    fills: dict[str, int] = field(default_factory=dict)
    first_rows: dict[str, list[int]] = field(default_factory=dict)


class RuleSet:
    """The rules of a preprocessing section with their parameters cast once to the column dtypes."""

    def __init__(self, section: PreprocessingSection, columns: tuple[Column, ...]) -> None:
        by_name = {column.name: column for column in columns}
        self._missing = tuple(
            _Missing(rule.column, rule_id(RULE_MISSING, rule.column), _fill_value(rule.value, by_name[rule.column]))
            for rule in section.missing
            if rule.action is not MissingAction.KEEP
        )
        self._range = tuple(
            _Range(rule.column, rule_id(RULE_RANGE, rule.column), *_bounds(rule.min, rule.max, by_name[rule.column]))
            for rule in section.range
        )
        self._ordering = tuple(_Ordering(rule.key, rule.time) for rule in section.ordering)
        self.drop_ids = (
            *(rule.rule_id for rule in self._missing if rule.fill is None),
            *(rule.rule_id for rule in self._range),
            *(rule_id for rule in self._ordering for rule_id in (rule.duplicate_id, rule.out_of_order_id)),
        )
        self.fill_columns = tuple(rule.column for rule in self._missing if rule.fill is not None)

    def apply(self, batch: Batch, offset: int) -> tuple[Batch, BatchCounts]:
        """The surviving rows of `batch`, whose first row has global index `offset`, and what each rule did."""
        counts = BatchCounts(rows_in=batch.rows)
        keep = np.ones(batch.rows, dtype=np.bool_)
        arrays = dict(batch)
        for missing in self._missing:
            hit = keep & np.isnan(arrays[missing.column])
            if missing.fill is None:
                _tally(counts, counts.drops, missing.rule_id, missing.rule_id, hit, offset)
                keep &= ~hit
            else:
                _tally(counts, counts.fills, missing.column, missing.rule_id, hit, offset)
                arrays[missing.column] = np.where(hit, missing.fill, arrays[missing.column])
        for bounds in self._range:
            values = arrays[bounds.column]
            hit = keep & ((values < bounds.low) | (values > bounds.high))  # false for NaN, left to the missing rule
            _tally(counts, counts.drops, bounds.rule_id, bounds.rule_id, hit, offset)
            keep &= ~hit
        for ordering in self._ordering:
            duplicate, out_of_order = ordering.flags(arrays, keep)
            _tally(counts, counts.drops, ordering.duplicate_id, ordering.duplicate_id, duplicate, offset)
            _tally(counts, counts.drops, ordering.out_of_order_id, ordering.out_of_order_id, out_of_order, offset)
            keep &= ~(duplicate | out_of_order)
        counts.rows_out = int(np.count_nonzero(keep))
        return Batch({name: array[keep] for name, array in arrays.items()}, batch.partition), counts


class RuleReport:
    """The totals over every batch, as written to the report: zero counts included, first rows capped per rule."""

    def __init__(self, rules: RuleSet) -> None:
        self.rows_in = 0
        self.rows_out = 0
        self._drops = dict.fromkeys(rules.drop_ids, 0)
        self._fills = dict.fromkeys(rules.fill_columns, 0)
        self._first_rows: dict[str, list[int]] = {}

    def add(self, counts: BatchCounts) -> None:
        self.rows_in += counts.rows_in
        self.rows_out += counts.rows_out
        for rule, dropped in counts.drops.items():
            self._drops[rule] += dropped
        for column, filled in counts.fills.items():
            self._fills[column] += filled
        for rule, rows in counts.first_rows.items():
            kept = self._first_rows.setdefault(rule, [])
            kept.extend(rows[: REPORT_FIRST_ROWS - len(kept)])

    def as_dict(self) -> dict[str, Any]:
        return {
            "rows_in": self.rows_in,
            "rows_out": self.rows_out,
            "drops": dict(self._drops),
            "fills": dict(self._fills),
            "first_rows": {rule: list(rows) for rule, rows in self._first_rows.items()},
        }


def rule_id(*parts: str) -> str:
    """A rule's report id, e.g. `range.temperature` or `ordering.sensor_id.duplicate`."""
    return RULE_ID_SEPARATOR.join(parts)


@dataclass(frozen=True)
class _Missing:
    """A missing-value rule that acts: it drops when `fill` is None, else it fills with `fill`."""

    column: str
    rule_id: str
    fill: np.generic | None


@dataclass(frozen=True)
class _Range:
    column: str
    rule_id: str
    low: np.generic
    high: np.generic


@dataclass
class _Ordering:
    """One key's ordering rule and its state: the running time maximum per key value seen so far."""

    key: str
    time: str
    maxima: dict[int, np.int64] = field(default_factory=dict)

    @property
    def duplicate_id(self) -> str:
        return rule_id(RULE_ORDERING, self.key, ORDERING_DUPLICATE)

    @property
    def out_of_order_id(self) -> str:
        return rule_id(RULE_ORDERING, self.key, ORDERING_OUT_OF_ORDER)

    def flags(self, arrays: dict[str, NDArray[Any]], keep: Mask) -> tuple[Mask, Mask]:
        """Duplicate (time equal to the key's running maximum) and out-of-order (below it) rows among `keep`.

        One stable sort groups the surviving rows by key, keeping input order within a key; segments start where the
        sorted keys change. Per key present, the running maximum before each row comes from one cumulative maximum
        seeded with the carried maximum, all in the time column's int64, so no float rounding merges distinct times.
        A key's first row ever is never compared.
        """
        duplicate = np.zeros(keep.size, dtype=np.bool_)
        out_of_order = np.zeros(keep.size, dtype=np.bool_)
        rows = np.flatnonzero(keep)
        if rows.size == 0:
            return duplicate, out_of_order
        keys = arrays[self.key][rows]
        times = arrays[self.time][rows]
        order = np.argsort(keys, kind="stable")
        grouped = keys[order]
        starts = np.flatnonzero(grouped[1:] != grouped[:-1]) + 1
        for segment in np.split(order, starts):
            key = int(keys[segment[0]])
            segment_times = times[segment]
            seen = key in self.maxima
            carry = self.maxima[key] if seen else segment_times[0]
            running = np.maximum.accumulate(np.concatenate(([carry], segment_times)))
            previous = running[:-1]
            compared = np.ones(segment.size, dtype=np.bool_)
            compared[0] = seen
            duplicate[rows[segment]] = compared & (segment_times == previous)
            out_of_order[rows[segment]] = compared & (segment_times < previous)
            self.maxima[key] = running[-1]
        return duplicate, out_of_order


def _fill_value(value: int | float | None, column: Column) -> np.generic | None:
    return None if value is None else column.scalar(value)


def _bounds(low: int | float, high: int | float, column: Column) -> tuple[np.generic, np.generic]:
    """The bounds in the column's dtype: exact on an int column, whose bounds are in-range ints (schema checks)."""
    return column.scalar(low), column.scalar(high)


def _tally(counts: BatchCounts, totals: dict[str, int], name: str, rule: str, hit: Mask, offset: int) -> None:
    count = int(np.count_nonzero(hit))
    totals[name] = count
    if count:
        counts.first_rows[rule] = (offset + np.flatnonzero(hit)[:REPORT_FIRST_ROWS]).tolist()
