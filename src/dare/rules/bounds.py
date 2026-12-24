"""The range family (named `range`): a row with a value outside the rule's bounds in any of its columns is dropped."""

from collections.abc import Mapping
from typing import Any

import numpy as np
from numpy.typing import NDArray

from dare.constants import RULE_RANGE
from dare.rules.base import Mask, RuleFamily, Tally
from dare.rules.registry import register_rule_family
from dare.schema import Column, RangeRule, check_range_rule


@register_rule_family
class RangeFamily(RuleFamily[RangeRule]):
    """One hit over the rule's columns, each column's bounds cast to its dtype."""

    name = RULE_RANGE
    Parameters = RangeRule

    def __init__(self, rule: RangeRule, columns: Mapping[str, Column]) -> None:
        super().__init__(rule, columns)
        self._bounds = {name: (_bound(rule.min, columns[name]), _bound(rule.max, columns[name])) for name in rule.names}

    @classmethod
    def check(cls, rule: RangeRule, columns: Mapping[str, Column], path: str) -> None:
        check_range_rule(rule, columns, path)

    def apply(self, arrays: Mapping[str, NDArray[Any]], keep: Mask, tally: Tally) -> None:
        outside = np.zeros(keep.size, dtype=np.bool_)
        for name, (low, high) in self._bounds.items():
            values = arrays[name]
            outside |= (values < low) | (values > high)  # false for NaN, left to the missing rule
        tally.drop(self.own_id, keep & outside)


def _bound(value: int | float, column: Column) -> np.generic:
    """A bound in the column's dtype: exact on an int column, whose bounds are in-range ints (schema checks), where an
    open side (`-.inf` as min, `.inf` as max) becomes the dtype's extreme, which no value passes."""
    if column.numpy_dtype.kind == "i" and isinstance(value, float):
        info = np.iinfo(column.numpy_dtype)
        return column.scalar(info.min if value < 0 else info.max)
    return column.scalar(value)
