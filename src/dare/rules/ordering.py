"""The ordering family: rows out of time order dropped, per key value (keyed) or per partition (keyless)."""

from collections.abc import Mapping
from typing import Any

import numpy as np
from numpy.typing import NDArray

from dare.constants import ORDERING_DUPLICATE, ORDERING_OUT_OF_ORDER, RULE_ORDERING
from dare.contract import Partition
from dare.rules.base import Mask, RuleFamily, Tally, rule_id
from dare.rules.registry import register_rule_family
from dare.schema import Column, OrderingRule, check_ordering_rule


@register_rule_family
class OrderingFamily(RuleFamily[OrderingRule]):
    """Duplicate (time equal to the running maximum) and out-of-order (below it) rows, dropped under two ids. Keyed: one
    running maximum per key value, carried across batches and partitions; keyless: one, restarted per partition. A row
    the rule drops never raises a maximum (its time is not above it), and rows dropped by an earlier rule never reach
    it."""

    name = RULE_ORDERING
    Parameters = OrderingRule

    def __init__(self, rule: OrderingRule, columns: Mapping[str, Column]) -> None:
        super().__init__(rule, columns)
        self._maxima: dict[int, np.int64] = {}
        self._maximum: np.int64 | None = None

    @classmethod
    def check(cls, rule: OrderingRule, columns: Mapping[str, Column], path: str) -> None:
        check_ordering_rule(rule, columns, path)

    @property
    def drop_ids(self) -> tuple[str, ...]:
        return tuple(
            rule_id(self.name, self.rule.subject, kind) for kind in (ORDERING_DUPLICATE, ORDERING_OUT_OF_ORDER)
        )

    def start_partition(self, label: Partition) -> None:
        self._maximum = None

    def apply(self, arrays: Mapping[str, NDArray[Any]], keep: Mask, tally: Tally) -> None:
        duplicate = np.zeros(keep.size, dtype=np.bool_)
        out_of_order = np.zeros(keep.size, dtype=np.bool_)
        rows = np.flatnonzero(keep)
        if rows.size:
            times = arrays[self.rule.time][rows]
            if self.rule.key is None:
                duplicate[rows], out_of_order[rows], self._maximum = _flags(times, self._maximum)
            else:
                self._keyed(arrays[self.rule.key][rows], times, rows, duplicate, out_of_order)
        duplicate_id, out_of_order_id = self.drop_ids
        tally.drop(duplicate_id, duplicate)
        tally.drop(out_of_order_id, out_of_order)

    def _keyed(
        self, keys: NDArray[Any], times: NDArray[Any], rows: NDArray[np.intp], duplicate: Mask, out_of_order: Mask
    ) -> None:
        """The flags of the surviving `rows`, whose keys and times are given, per key.

        One stable sort groups the rows by key, keeping input order within a key; segments start where the sorted keys
        change. Per key present, the running maximum before each row comes from one cumulative maximum seeded with the
        carried maximum. A key's first row ever is never compared.
        """
        order = np.argsort(keys, kind="stable")
        grouped = keys[order]
        starts = np.flatnonzero(grouped[1:] != grouped[:-1]) + 1
        for segment in np.split(order, starts):
            key = int(keys[segment[0]])
            duplicate[rows[segment]], out_of_order[rows[segment]], self._maxima[key] = _flags(
                times[segment], self._maxima.get(key)
            )


def _flags(times: NDArray[Any], carry: np.int64 | None) -> tuple[Mask, Mask, np.int64]:
    """The duplicate and out-of-order flags of `times`, in order, against the running maximum seeded with `carry` (None:
    the first time is never compared), and the new maximum. The maximum is int64, so an int32 time accumulates exactly
    and no float rounding merges distinct times."""
    compared = np.ones(times.size, dtype=np.bool_)
    compared[0] = carry is not None
    seed = np.int64(times[0]) if carry is None else carry
    running = np.maximum.accumulate(np.concatenate(([seed], times)))
    previous = running[:-1]
    return compared & (times == previous), compared & (times < previous), running[-1]
