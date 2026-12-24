"""The rule registry: families register by name, `build_rules` binds a project's rules, and `RuleSet` holds rules bound
to a contract and applies them to batches."""

import inspect
from collections.abc import Mapping, Sequence
from types import MappingProxyType
from typing import Any

import numpy as np
from pydantic import ValidationError

from dare.constants import (
    RULE_COLUMNS_SEPARATOR,
    RULE_FAMILY_KEY,
    RULE_ID_SEPARATOR,
    RULE_MISSING,
    RULE_ORDERING,
    RULE_RANGE,
)
from dare.contract import Batch, Partition
from dare.errors import ConfigError, Location, RuleError
from dare.rules.base import BatchCounts, RuleFamily, Tally
from dare.schema import Column, MissingAction, PreprocessingSection, Rule, Violation, check_rule, config_error

REGISTRY: dict[str, type[RuleFamily[Any]]] = {}


def register_rule_family[F: RuleFamily[Any]](cls: type[F]) -> type[F]:
    """Class decorator: register `cls` under `cls.name`, at the import of its module (dare's three families register
    when `dare.rules` is imported). A name that is empty, holds a rule-id or column separator (its ids would not read
    back) or is registered already, the built-ins' included; a `Parameters` that is not a `Rule` subclass; or a family
    or `Parameters` left abstract (a `Rule` without `subject`, a family without `apply`, which would fail at the first
    build outside the located configuration errors) is a programming error raised at that import as `ValueError`."""
    name = getattr(cls, "name", "")
    if not isinstance(name, str) or not name or RULE_ID_SEPARATOR in name or RULE_COLUMNS_SEPARATOR in name:
        raise ValueError(
            f"rule family name {name!r} must be a non-empty string holding neither {RULE_ID_SEPARATOR!r} nor "
            f"{RULE_COLUMNS_SEPARATOR!r}"
        )
    if name in REGISTRY:
        raise ValueError(f"rule family name {name!r} is already registered by {REGISTRY[name].__qualname__}")
    parameters = getattr(cls, "Parameters", None)
    if not (isinstance(parameters, type) and issubclass(parameters, Rule)):
        raise ValueError(f"{cls.__qualname__}.Parameters must be a subclass of {Rule.__name__}")
    abstract = [kind.__qualname__ for kind in (cls, parameters) if inspect.isabstract(kind)]
    if abstract:
        raise ValueError(f"{' and '.join(abstract)} must not be abstract: a rule family binds and applies rules")
    REGISTRY[name] = cls
    return cls


def build_rules(rules: Sequence[Mapping[str, Any]], columns: tuple[Column, ...], path: str, source: str) -> "RuleSet":
    """The rule set of a project's rules over the contract `columns`, each bound once, in list order, a refusal located
    at `source`. Each entry names its registered family under `family` beside the family's parameters, which its
    `Parameters` model validates; each rule is checked as dare's own are (`check_rule`, one claim set per family), and
    the ids it reports under (its drop ids and, when it fills, its own id) must differ from every earlier rule's, whose
    counts or first rows it would merge with. A failure is a `ConfigError` at `<path>.<index>` or below it."""
    by_name = {column.name: column for column in columns}
    claims: dict[str, set[str]] = {}
    reported: set[str] = set()
    bound_rules: list[RuleFamily[Any]] = []
    for index, entry in enumerate(rules):
        at = f"{path}.{index}"
        family = _family(entry, f"{at}.{RULE_FAMILY_KEY}")
        parameters = {key: value for key, value in entry.items() if key != RULE_FAMILY_KEY}
        try:
            rule: Rule = family.Parameters.model_validate(parameters)
        except ValidationError as exc:
            raise config_error(exc, parameters, at) from exc
        check_rule(rule, family.check, by_name, claims.setdefault(family.name, set()), at, family.name)
        bound = family(rule, by_name)
        ids = (*bound.drop_ids, *((bound.own_id,) if bound.fill_columns else ()))
        repeated = next((report_id for report_id in ids if report_id in reported), None)
        if repeated is not None:
            raise ConfigError(at, f"rule id {repeated!r} is already reported by an earlier rule")
        reported.update(ids)
        bound_rules.append(bound)
    return RuleSet.of(bound_rules, by_name, source)


class RuleSet:
    """Rules bound to a contract, their parameters cast once to the column dtypes, applied in order batch by batch."""

    def __init__(self, section: PreprocessingSection, columns: tuple[Column, ...], source: str = "") -> None:
        """The rules of dare's preprocessing section, family by family in field order (a `keep` missing rule binds to
        nothing), a refusal located at `source`."""
        pairs: list[tuple[type[RuleFamily[Any]], Rule]] = [
            *((REGISTRY[RULE_MISSING], rule) for rule in section.missing if rule.action is not MissingAction.KEEP),
            *((REGISTRY[RULE_RANGE], rule) for rule in section.range),
            *((REGISTRY[RULE_ORDERING], rule) for rule in section.ordering),
        ]
        by_name = {column.name: column for column in columns}
        self._adopt([family(rule, by_name) for family, rule in pairs], by_name, source)

    @classmethod
    def of(cls, bound_rules: Sequence[RuleFamily[Any]], by_name: Mapping[str, Column], source: str) -> "RuleSet":
        """The rule set of `bound_rules`, each already bound over `by_name`: the registry's constructor, which
        `build_rules` calls after binding each rule."""
        rules = cls.__new__(cls)
        rules._adopt(bound_rules, by_name, source)
        return rules

    def _adopt(self, bound_rules: Sequence[RuleFamily[Any]], by_name: Mapping[str, Column], source: str) -> None:
        """The `bound_rules` over the contract's columns `by_name`, applied in order, a refusal located at `source`."""
        self._columns = by_name
        self._source = source
        self._rules = tuple(bound_rules)
        self._partition: Partition | None = None
        self._batch = 0
        self._first_row = 0
        self.drop_ids: tuple[str, ...] = tuple(drop_id for bound in self._rules for drop_id in bound.drop_ids)
        self.fill_columns: tuple[str, ...] = tuple(
            dict.fromkeys(column for bound in self._rules for column in bound.fill_columns)
        )

    def apply(self, batch: Batch, offset: int) -> tuple[Batch, BatchCounts]:
        """The surviving rows of `batch`, whose first row has global index `offset`, and what each rule did.

        A batch of another partition than the one before restarts each rule's per-partition state (`start_partition`)
        and the partition's batch and row counts. The batch's first row dropped by a rule whose `on_violation` is
        `fail` (a row is dropped once, by the first rule that drops it) raises `RuleError` at the partition, the batch
        within it and that row, naming the id the row was dropped under: since a rule's verdict on a row depends on the
        rows before it only, the row a row-by-row pass refuses first, for any batch size."""
        if batch.partition != self._partition:
            self._partition = batch.partition
            self._batch = 0
            self._first_row = 0
            for bound in self._rules:
                bound.start_partition(batch.partition)
        counts = BatchCounts(rows_in=batch.rows, partition=batch.partition)
        keep = np.ones(batch.rows, dtype=np.bool_)
        arrays = dict(batch)
        refusals: list[tuple[int, str]] = []
        for bound in self._rules:
            keep.flags.writeable = False
            tally = Tally(bound, arrays, self._columns, keep, offset, counts)
            bound.apply(MappingProxyType(arrays), keep, tally)
            if bound.rule.on_violation is Violation.FAIL and tally.first_drop is not None:
                refusals.append(tally.first_drop)
            keep = keep & ~tally.dropped
        if refusals:
            row, refused = min(refusals)
            location = Location(self._source, self._batch, self._first_row, partition=batch.partition)
            raise RuleError(location.spanning(batch.rows), f"rule {refused} refuses row {self._first_row + row}")
        self._batch += 1
        self._first_row += batch.rows
        counts.rows_out = int(np.count_nonzero(keep))
        return Batch({name: array[keep] for name, array in arrays.items()}, batch.partition), counts


def _family(entry: Mapping[str, Any], path: str) -> type[RuleFamily[Any]]:
    """The registered family `entry` names; its name is checked to be a string before the lookup, since a list or a
    mapping there is unhashable."""
    if RULE_FAMILY_KEY not in entry:
        raise ConfigError(path, "every rule names its family")
    name = entry[RULE_FAMILY_KEY]
    if not isinstance(name, str):
        raise ConfigError(path, f"rule family {name!r} is not a string (got {type(name).__name__})")
    family = REGISTRY.get(name)
    if family is None:
        raise ConfigError(path, f"unknown rule family {name!r}; registered families: {', '.join(family_names())}")
    return family


def family_names() -> list[str]:
    """Every registered family's name, sorted."""
    return sorted(REGISTRY)
