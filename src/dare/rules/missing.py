"""The missing-value family: a NaN in a rule's columns drops its row, or is filled column by column."""

from collections.abc import Mapping
from typing import Any

import numpy as np
from numpy.typing import NDArray

from dare.constants import RULE_MISSING
from dare.rules.base import Mask, RuleFamily, Tally
from dare.rules.registry import register_rule_family
from dare.schema import Column, MissingAction, MissingRule, check_missing_rule


@register_rule_family
class MissingFamily(RuleFamily[MissingRule]):
    """`drop`: one hit, a NaN in any of the rule's columns among the surviving rows; `fill`: each column filled where it
    holds a NaN among the surviving rows, counted under that column, its rows under the rule's id (a column's valid
    value is never overwritten because another column holds a NaN); `keep`: nothing."""

    name = RULE_MISSING
    Parameters = MissingRule

    def __init__(self, rule: MissingRule, columns: Mapping[str, Column]) -> None:
        super().__init__(rule, columns)
        value = rule.value
        self._values = (
            {name: columns[name].scalar(value) for name in rule.names}
            if rule.action is MissingAction.FILL and value is not None
            else {}
        )

    @classmethod
    def check(cls, rule: MissingRule, columns: Mapping[str, Column], path: str) -> None:
        check_missing_rule(rule, columns, path)

    @property
    def drop_ids(self) -> tuple[str, ...]:
        return (self.own_id,) if self.rule.action is MissingAction.DROP else ()

    @property
    def fill_columns(self) -> tuple[str, ...]:
        return tuple(self._values)

    def apply(self, arrays: Mapping[str, NDArray[Any]], keep: Mask, tally: Tally) -> None:
        if self.rule.action is MissingAction.DROP:
            tally.drop(self.own_id, keep & np.logical_or.reduce([np.isnan(arrays[name]) for name in self.rule.names]))
        for name, value in self._values.items():
            tally.fill(name, keep & np.isnan(arrays[name]), value)
