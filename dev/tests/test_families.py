"""Rule families: a family registered outside the package, the registry's refusals at registration, at load and in code,
the per-rule checks in a `Workflow` and in `build_rules`, rules over several columns, `on_violation: fail` located per
partition, keyless ordering per partition, NaT times, the report's partitions, every refusal of `Tally`, each rule bound
once by `build_rules`, and dare's own preprocessing through the package."""

import copy
import json
from collections.abc import Callable, Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any, ClassVar

import numpy as np
import pytest
import yaml
from basins import BasinsWorkflow, write_archive
from numpy.typing import NDArray
from stations import COLUMNS as STATIONS
from stations import SUFFIX, write_source
from test_config import BASE

from dare import (
    FLAT_PARTITION,
    AccessMode,
    Batch,
    Column,
    ColumnRule,
    ConfigError,
    DatasetSection,
    Dtype,
    Frozen,
    Mask,
    OrderingRule,
    Partition,
    PreprocessingSection,
    RangeRule,
    Resource,
    Role,
    Rule,
    RuleError,
    RuleFamily,
    StreamSection,
    Tally,
    Violation,
    keys,
    load_config,
    load_workflow,
    register_rule_family,
    rule_id,
    run_task,
    target_dir,
)
from dare.constants import REPORT_FILE, TEMP_SUFFIX
from dare.rules import REGISTRY, RuleReport, RuleSet, build_rules, family_names
from dare.stages import run_preprocessing, run_reading
from dare.storage import open_intermediate

type Act = Callable[[Mapping[str, NDArray[Any]], Mask, Tally], None]
type Register = Callable[[type[RuleFamily[Any]]], type[RuleFamily[Any]]]

NAT = np.iinfo(np.int64).min  # NaT as int64 days: how a date-time reaches the rules
TASK = "cleaned"
FIVE_KEYS = {"rows_in", "rows_out", "drops", "fills", "first_rows"}
COLUMNS = (
    Column(name="a", dtype=Dtype.FLOAT32, role=Role.VALUE, nullable=True),
    Column(name="b", dtype=Dtype.FLOAT32, role=Role.VALUE, nullable=True),
    Column(name="k", dtype=Dtype.INT64, role=Role.VALUE),
    Column(name="t", dtype=Dtype.INT32, role=Role.TIME),
)


class Columns(ColumnRule):
    """The test families' parameters: the columns a rule watches."""


class Constant(RuleFamily[Columns]):
    """Drops a row whose first column holds 0, under one id whatever its columns."""

    name = "constant"
    Parameters = Columns

    @classmethod
    def check(cls, rule: Columns, columns: Mapping[str, Column], path: str) -> None:
        """No refusal of its own."""

    @property
    def drop_ids(self) -> tuple[str, ...]:
        return (rule_id(self.name, "any"),)

    def apply(self, arrays: Mapping[str, NDArray[Any]], keep: Mask, tally: Tally) -> None:
        tally.drop(self.drop_ids[0], keep & (arrays[self.rule.names[0]] == 0))


class Alias(Constant):
    """Drops under `missing.<subject>`, the id under which dare's missing rule on that column reports."""

    name = "alias"

    @property
    def drop_ids(self) -> tuple[str, ...]:
        return (rule_id("missing", self.rule.subject),)


class Probe(RuleFamily[Columns]):
    """Drops under its own id and fills its columns as its subclass's `act` says: a family that breaks the rules on
    purpose, bound without registration."""

    name = "probe"
    Parameters = Columns
    act: ClassVar[Act]

    @classmethod
    def check(cls, rule: Columns, columns: Mapping[str, Column], path: str) -> None:
        """No refusal of its own."""

    @property
    def fill_columns(self) -> tuple[str, ...]:
        return self.rule.names

    def apply(self, arrays: Mapping[str, NDArray[Any]], keep: Mask, tally: Tally) -> None:
        type(self).act(arrays, keep, tally)


class Unbound(Rule):
    """Parameters without `subject`: abstract."""


class Labelled(Rule):
    """Parameters naming their subject outright: a rule over no column."""

    label: str

    @property
    def subject(self) -> str:
        return self.label


class Tagged(RuleFamily[Labelled]):
    """Drops nothing, under `tagged.<label>`."""

    name = "tagged"
    Parameters = Labelled

    @classmethod
    def check(cls, rule: Labelled, columns: Mapping[str, Column], path: str) -> None:
        """No refusal of its own."""

    def apply(self, arrays: Mapping[str, NDArray[Any]], keep: Mask, tally: Tally) -> None:
        tally.drop(self.own_id, np.zeros_like(keep))


@pytest.fixture
def register() -> Iterator[Register]:
    """`register(cls)`: register a test family; every family registered this way is removed at teardown."""
    names: list[str] = []

    def add(cls: type[RuleFamily[Any]]) -> type[RuleFamily[Any]]:
        register_rule_family(cls)
        names.append(cls.name)
        return cls

    yield add
    for name in names:
        REGISTRY.pop(name, None)


def bound(rules: Sequence[Mapping[str, Any]], columns: tuple[Column, ...] = COLUMNS) -> RuleSet:
    return build_rules(rules, columns, "rules", source="source")


def batch(**arrays: Sequence[Any]) -> Batch:
    """A flat batch of the test contract, each column given or zeros."""
    rows = len(next(iter(arrays.values())))
    return Batch({column.name: np.array(arrays.get(column.name, [0] * rows), column.numpy_dtype) for column in COLUMNS})


# --- a project's stream cleaned through run_task ---


def day_columns(time: Dtype = Dtype.INT32, key: bool = False) -> tuple[Column, ...]:
    return (
        Column(name="day", dtype=time, role=Role.TIME, unit="D"),
        Column(name="gauge", dtype=Dtype.INT64, role=Role.KEY if key else Role.VALUE),
        Column(name="level", dtype=Dtype.INT64, role=Role.VALUE),
    )


class Kept:
    """A plain consumer keeping every batch it receives."""

    def __init__(self) -> None:
        self.batches: list[Batch] = []

    def consume(self, directory: Path, batch: Batch) -> None:
        self.batches.append(batch)

    def finish(self, directory: Path) -> int:
        return sum(batch.rows for batch in self.batches)

    def rows(self, label: Partition, name: str = "day") -> list[int]:
        return [value for batch in self.batches if batch.partition == label for value in batch[name].tolist()]


def run_rules(
    directory: Path,
    partitions: Mapping[Partition, Mapping[str, Sequence[int]]],
    rules: Sequence[dict[str, Any]],
    batch_rows: int,
    columns: tuple[Column, ...] | None = None,
) -> tuple[Kept, dict[str, Any]]:
    """`partitions`, stored in one archive in `directory`, streamed through `run_task` with `rules` at `batch_rows`:
    what the consumer kept, and the report."""
    columns = columns or day_columns()
    stored = {
        label: {column.name: np.array(arrays[column.name], column.numpy_dtype) for column in columns}
        for label, arrays in partitions.items()
    }
    source = write_archive(directory / "r.npz", stored)
    resource = Resource(
        reader="basins", source=str(source), columns=columns, access=AccessMode.STREAM, rules=tuple(rules)
    )
    kept = Kept()
    out = directory / "out"
    manifest = run_task(
        task=TASK,
        root=out,
        inputs={"readings": resource},
        stream=StreamSection(batch_rows=batch_rows, prefetch_batches=0),
        sections={},
        consumer=kept,
    )
    report: dict[str, Any] = json.loads((target_dir(out, TASK, manifest.key) / REPORT_FILE).read_text("utf-8"))
    return kept, report


def refusal(
    directory: Path,
    partitions: Mapping[Partition, Mapping[str, Sequence[int]]],
    rules: Sequence[dict[str, Any]],
    batch_rows: int,
) -> str:
    """The `RuleError` a run over `partitions` raises, after its source, once the run is seen to publish nothing: no
    target and no temporary sibling under the task's directory."""
    with pytest.raises(RuleError) as caught:
        run_rules(directory, partitions, rules, batch_rows)
    task = directory / "out" / TASK
    assert not task.exists() or list(task.iterdir()) == []
    prefix = f"source={directory / 'r.npz'} "
    text = str(caught.value)
    assert text.startswith(prefix)
    return text.removeprefix(prefix)


def days(*values: int) -> dict[str, list[int]]:
    """A partition of the day columns: `values` as its days, gauge 0 and level 0 throughout."""
    return {"day": list(values), "gauge": [0] * len(values), "level": [0] * len(values)}


TWO_PARTITIONS = {"p1": days(3, 5, 5, 4), "p2": days(1, 2)}
KEYLESS = {"family": "ordering", "time": "day"}
DUPLICATE, OUT_OF_ORDER = "ordering.day.duplicate", "ordering.day.out_of_order"


@pytest.mark.parametrize("batch_rows", [3, 1000])
def test_keyless_ordering_restarts_at_each_partition(tmp_path: Path, batch_rows: int) -> None:
    kept, report = run_rules(tmp_path, TWO_PARTITIONS, [KEYLESS], batch_rows)
    assert kept.rows("p1") == [3, 5] and kept.rows("p2") == [1, 2]
    assert report["drops"] == report["partitions"]["p1"]["drops"] == {DUPLICATE: 1, OUT_OF_ORDER: 1}
    assert report["partitions"]["p2"]["drops"] == {DUPLICATE: 0, OUT_OF_ORDER: 0}


def test_a_failing_rule_refuses_its_first_violating_row(tmp_path: Path) -> None:
    failing = {**KEYLESS, "on_violation": "fail"}
    refused = refusal(tmp_path / "duplicate", TWO_PARTITIONS, [failing], 3)
    assert refused == f"partition=p1 batch=0 rows=0-2: rule {DUPLICATE} refuses row 2"
    earlier = {"p1": days(3, 2, 3)}  # out of order before a duplicate
    refused = refusal(tmp_path / "earlier", earlier, [failing], 3)
    assert refused == f"partition=p1 batch=0 rows=0-2: rule {OUT_OF_ORDER} refuses row 1"


@pytest.mark.parametrize(("batch_rows", "where"), [(1000, "batch=0 rows=0-3"), (1, "batch=2 rows=2-2")])
def test_of_two_failing_rules_the_earlier_row_is_refused(tmp_path: Path, batch_rows: int, where: str) -> None:
    partitions = {"p1": {"day": [1, 3, 2, 4], "gauge": [0] * 4, "level": [5, 5, 5, 99]}}
    rules: list[dict[str, Any]] = [
        {"family": "range", "column": "level", "min": 0, "max": 10, "on_violation": "fail"},
        {**KEYLESS, "on_violation": "fail"},
    ]
    refused = refusal(tmp_path, partitions, rules, batch_rows)
    assert refused == f"partition=p1 {where}: rule {OUT_OF_ORDER} refuses row 2"


@pytest.mark.parametrize("batch_rows", [2, 1000])
def test_nat_reaches_the_rules_as_the_earliest_time(tmp_path: Path, batch_rows: int) -> None:
    columns = day_columns(Dtype.INT64, key=True)
    keyless = {"p1": {"day": [NAT, NAT, 5, NAT], "gauge": [1] * 4, "level": [0] * 4}}
    kept, report = run_rules(tmp_path / "keyless", keyless, [KEYLESS], batch_rows, columns)
    assert kept.rows("p1") == [NAT, 5]
    assert report["drops"] == {DUPLICATE: 1, OUT_OF_ORDER: 1}

    keyed = {
        "p1": {"day": [NAT, 5, 3], "gauge": [1, 1, 2], "level": [0] * 3},
        "p2": {"day": [NAT, NAT], "gauge": [1, 3], "level": [0] * 2},  # key 1's maximum, 5, carried into p2
    }
    keyed_rule = {"family": "ordering", "key": "gauge", "time": "day"}
    kept, report = run_rules(tmp_path / "keyed", keyed, [keyed_rule], batch_rows, columns)
    assert kept.rows("p1") == [NAT, 5, 3] and kept.rows("p2", "gauge") == [3]
    assert report["drops"] == {"ordering.gauge.duplicate": 0, "ordering.gauge.out_of_order": 1}

    ranged = {"p1": {"day": [NAT, 5], "gauge": [1, 1], "level": [0, 0]}}
    for name, low, survivors in (("closed", 0, [5]), ("open", -float("inf"), [NAT, 5])):
        range_rule = {"family": "range", "column": "day", "min": low, "max": 10}
        kept, _ = run_rules(tmp_path / name, ranged, [range_rule], batch_rows, columns)
        assert kept.rows("p1") == survivors


def test_the_report_counts_each_listed_partition(tmp_path: Path) -> None:
    _, report = run_rules(tmp_path / "three", {**TWO_PARTITIONS, "p3": days()}, [KEYLESS], 3)
    assert list(report["partitions"]) == ["p1", "p2", "p3"]
    zero = {DUPLICATE: 0, OUT_OF_ORDER: 0}
    assert report["partitions"]["p3"] == {"rows_in": 0, "rows_out": 0, "drops": zero, "fills": {}}
    for rule, dropped in report["drops"].items():
        assert sum(entry["drops"][rule] for entry in report["partitions"].values()) == dropped
    for name, label in (("flat", FLAT_PARTITION), ("named", "p1")):  # one partition: the five keys only
        _, single = run_rules(tmp_path / name, {label: TWO_PARTITIONS["p1"]}, [KEYLESS], 3)
        assert set(single) == FIVE_KEYS


def test_a_family_registered_outside_the_package_cleans_the_stream(tmp_path: Path, register: Register) -> None:
    register(Constant)
    kept, report = run_rules(tmp_path, TWO_PARTITIONS, [{"family": "constant", "column": "level"}, KEYLESS], 1000)
    assert kept.batches == []  # every level is 0
    assert report["drops"] == {"constant.any": 6, DUPLICATE: 0, OUT_OF_ORDER: 0}


# --- the registry's refusals: at registration, at load and in code ---


def family(**attributes: Any) -> type[RuleFamily[Any]]:
    """A subclass of `Constant` named `fresh`, `attributes` set on it."""
    made: type[RuleFamily[Any]] = type("Family", (Constant,), {"name": "fresh", **attributes})
    return made


SEPARATORS = "must be a non-empty string holding neither '.' nor '+'"


@pytest.mark.parametrize(
    ("attributes", "message"),
    [
        ({"name": "range"}, "rule family name 'range' is already registered by RangeFamily"),
        ({"name": "a.b"}, f"rule family name 'a.b' {SEPARATORS}"),
        ({"name": "a+b"}, f"rule family name 'a+b' {SEPARATORS}"),
        ({"name": ""}, f"rule family name '' {SEPARATORS}"),
        ({"Parameters": int}, "Family.Parameters must be a subclass of Rule"),
        ({"Parameters": Unbound}, "Unbound must not be abstract: a rule family binds and applies rules"),
    ],
)
def test_a_family_is_refused_at_registration(attributes: dict[str, Any], message: str) -> None:
    before = dict(REGISTRY)
    with pytest.raises(ValueError) as caught:
        register_rule_family(family(**attributes))
    assert str(caught.value) == message
    assert before == REGISTRY


def test_an_abstract_family_is_refused_at_registration() -> None:
    unapplied: type[RuleFamily[Any]] = type(
        "Unapplied", (RuleFamily,), {"name": "fresh", "Parameters": Columns, "check": Constant.__dict__["check"]}
    )
    with pytest.raises(ValueError) as caught:
        register_rule_family(unapplied)
    assert str(caught.value) == "Unapplied must not be abstract: a rule family binds and applies rules"
    assert "fresh" not in REGISTRY


def test_a_family_is_registered_once(register: Register) -> None:
    register(Constant)
    with pytest.raises(ValueError) as caught:
        register_rule_family(Constant)
    assert str(caught.value) == "rule family name 'constant' is already registered by Constant"


FAMILY_REFUSALS = [
    ({"column": "a"}, "0.family", "every rule names its family"),
    ({"family": ["range"]}, "0.family", "rule family ['range'] is not a string (got list)"),
    ({"family": "absent"}, "0.family", "unknown rule family 'absent'; registered families: {families}"),
    (
        {"family": "range", "column": "k", "min": "x", "max": 1},
        "0.min",
        "Input should be a valid integer; Input should be a valid number (got 'x': str)",
    ),
]


def expected(message: str) -> str:
    """`message` with the registered families' names, which other test modules may extend at import, filled in."""
    return message.format(families=", ".join(family_names()))


@pytest.mark.parametrize(("rule", "where", "message"), FAMILY_REFUSALS)
def test_build_rules_refuses_a_rule(rule: dict[str, Any], where: str, message: str) -> None:
    with pytest.raises(ConfigError) as caught:
        bound([rule])
    assert str(caught.value) == f"rules.{where}: {expected(message)}"


def basins_config(tmp_path: Path, rules: list[dict[str, Any]]) -> Path:
    """The sample's root streaming a source no load reads, with `rules`."""
    columns = [column.model_dump(mode="json", exclude_defaults=True) for column in COLUMNS]
    readings = {"reader": "basins", "source": "r.npz", "columns": columns, "access": "stream", "rules": rules}
    data = {
        "inputs": {"readings": readings},
        "stream": {"batch_rows": 10, "prefetch_batches": 0},
        "outputs": {"root": "out"},
        "basins": {"scale": 1.0},
    }
    path = tmp_path / "base.yaml"
    path.write_text(yaml.safe_dump(data), encoding="utf-8")
    return path


FILL_FAILING = {"family": "missing", "column": "a", "action": "fill", "value": 0, "on_violation": "fail"}


@pytest.mark.parametrize(
    ("rule", "where", "message"),
    [*FAMILY_REFUSALS, (FILL_FAILING, "0.on_violation", "only a dropping missing rule can fail")],
)
def test_load_config_refuses_a_rule(tmp_path: Path, rule: dict[str, Any], where: str, message: str) -> None:
    config = basins_config(tmp_path, [rule])
    with pytest.raises(ConfigError) as caught:
        load_config(BasinsWorkflow, config, [], [])
    assert str(caught.value) == f"{config}: inputs.readings.rules.{where}: {expected(message)}"


class SharedRoot(Frozen):
    shared: Resource


def test_a_top_level_resource_has_its_rules_checked_at_load(tmp_path: Path) -> None:
    columns = [column.model_dump(mode="json", exclude_defaults=True) for column in COLUMNS]
    rule = {"family": "range", "column": "k", "min": 0, "max": "x"}
    shared = {"reader": "basins", "source": "r.npz", "columns": columns, "access": "stream", "rules": [rule]}
    config = tmp_path / "shared.yaml"
    config.write_text(yaml.safe_dump({"shared": shared}), encoding="utf-8")
    with pytest.raises(ConfigError) as caught:
        load_config(SharedRoot, config, [], [])
    assert str(caught.value) == (
        f"{config}: shared.rules.0.max: Input should be a valid integer; Input should be a valid number (got 'x': str)"
    )


COLUMN_REFUSALS = [
    ({"column": "a", "columns": ["b"]}, "columns", "a rule takes column or columns, not both"),
    ({}, "columns", "a rule needs column or a non-empty columns list"),
    ({"columns": []}, "columns", "a rule needs column or a non-empty columns list"),
    ({"columns": ["a", "b", "a"]}, "columns", "column 'a' is listed twice"),
    ({"columns": ["a", "zz"]}, "columns", "unknown column 'zz'"),
    ({"column": "zz"}, "column", "unknown column 'zz'"),
]


@pytest.mark.parametrize(("names", "field", "message"), COLUMN_REFUSALS)
def test_build_rules_checks_a_rules_columns(names: dict[str, Any], field: str, message: str) -> None:
    with pytest.raises(ConfigError) as caught:
        bound([{"family": "missing", "action": "drop", **names}])
    assert str(caught.value) == f"rules.0.{field}: {message}"


def workflow_file(tmp_path: Path, columns: list[dict[str, Any]], **families: Any) -> Path:
    """dare's workflow of the configuration tests, its contract `columns` and its preprocessing rules `families`."""
    content = copy.deepcopy(BASE)
    content["dataset"]["columns"] = columns
    content["preprocessing"] = {"batch_rows": 100, "prefetch_batches": 0, **families}
    path = tmp_path / "workflow.yaml"
    path.write_text(yaml.safe_dump(content), encoding="utf-8")
    return path


@pytest.mark.parametrize(("names", "field", "message"), COLUMN_REFUSALS)
def test_a_workflow_checks_a_rules_columns(tmp_path: Path, names: dict[str, Any], field: str, message: str) -> None:
    nullable = [{"name": name, "dtype": "float32", "role": "value", "nullable": True} for name in ("a", "b")]
    config = workflow_file(tmp_path, [*BASE["dataset"]["columns"], *nullable], missing=[{"action": "drop", **names}])
    with pytest.raises(ConfigError) as caught:
        load_workflow(config, [], [])
    assert str(caught.value) == f"{config}: preprocessing.missing.0.{field}: {message}"


CLAIMED = (
    *(Column(name=name, dtype=Dtype.INT64, role=Role.VALUE) for name in ("a", "b", "a+b")),
    Column(name="t", dtype=Dtype.INT64, role=Role.TIME),
)
BOUNDS = {"min": 0, "max": 1}
CLAIMS = [
    ("range", [{"column": "a+b", **BOUNDS}, {"columns": ["a", "b"], **BOUNDS}], "1.columns", "'a+b'"),
    (
        "range",
        [{"column": "b", **BOUNDS}, {"column": "a", **BOUNDS}, {"columns": ["a", "b"], **BOUNDS}],
        "2.columns",
        "'a'",
    ),
    ("ordering", [{"time": "t"}, {"time": "t"}], "1.time", "'t'"),
]


@pytest.mark.parametrize(("name", "rules", "where", "claim"), CLAIMS)
def test_build_rules_refuses_a_second_claim(name: str, rules: list[dict[str, Any]], where: str, claim: str) -> None:
    with pytest.raises(ConfigError) as caught:
        bound([{"family": name, **rule} for rule in rules], CLAIMED)
    assert str(caught.value) == f"rules.{where}: a second {name} rule for {claim}"


@pytest.mark.parametrize(("name", "rules", "where", "claim"), CLAIMS)
def test_a_workflow_refuses_a_second_claim(
    tmp_path: Path, name: str, rules: list[dict[str, Any]], where: str, claim: str
) -> None:
    columns = [column.model_dump(mode="json", exclude_defaults=True) for column in CLAIMED]
    config = workflow_file(tmp_path, columns, **{name: rules})
    with pytest.raises(ConfigError) as caught:
        load_workflow(config, [], [])
    assert str(caught.value) == f"{config}: preprocessing.{name}.{where}: a second {name} rule for {claim}"


def test_a_repeated_bound_id_is_refused(tmp_path: Path, register: Register) -> None:
    register(Constant)
    register(Alias)
    twice = [{"family": "constant", "column": "a"}, {"family": "constant", "column": "b"}]
    with pytest.raises(ConfigError) as caught:
        bound(twice)
    assert str(caught.value) == "rules.1: rule id 'constant.any' is already reported by an earlier rule"
    config = basins_config(tmp_path, twice)
    with pytest.raises(ConfigError) as caught:
        load_config(BasinsWorkflow, config, [], [])
    assert str(caught.value) == (
        f"{config}: inputs.readings.rules.1: rule id 'constant.any' is already reported by an earlier rule"
    )
    aliased: list[dict[str, Any]] = [
        {"family": "missing", "column": "a", "action": "fill", "value": 0},
        {"family": "alias", "column": "a"},
    ]
    with pytest.raises(ConfigError) as caught:
        bound(aliased)
    assert str(caught.value) == "rules.1: rule id 'missing.a' is already reported by an earlier rule"


def test_a_rule_over_no_column_claims_its_subject(register: Register) -> None:
    register(Tagged)
    assert bound([{"family": "tagged", "label": "x"}, {"family": "tagged", "label": "y"}]).drop_ids == (
        "tagged.x",
        "tagged.y",
    )
    with pytest.raises(ConfigError) as caught:
        bound([{"family": "tagged", "label": "x"}, {"family": "tagged", "label": "x"}])
    assert str(caught.value) == "rules.1: a second tagged rule for 'x'"


@pytest.mark.parametrize("time", ["a", "k"])
def test_keyless_ordering_needs_an_int_time_column(time: str) -> None:
    with pytest.raises(ConfigError) as caught:
        bound([{"family": "ordering", "time": time}])
    assert str(caught.value) == f"rules.0.time: column {time!r} needs role time and an int dtype"


# --- several columns, open sides ---


def test_a_rule_over_several_columns_counts_a_row_once() -> None:
    rules = bound([{"family": "range", "columns": ["k", "t"], "min": 0, "max": 5}])
    kept, counts = rules.apply(batch(k=[1, 9, 9, 2], t=[1, 9, 2, 9]), 10)
    assert kept["k"].tolist() == [1]
    assert counts.drops == {"range.k+t": 3}
    assert counts.first_rows == {"range.k+t": [11, 12, 13]}


def test_a_missing_fill_over_two_columns_fills_each_where_it_is_missing() -> None:
    rules = bound([{"family": "missing", "columns": ["a", "b"], "action": "fill", "value": 7}])
    report = RuleReport(rules)
    filled, counts = rules.apply(batch(a=[np.nan, 1, np.nan, 3], b=[2, np.nan, np.nan, 4]), 0)
    report.add(counts)
    assert filled["a"].tolist() == [7, 1, 7, 3] and filled["b"].tolist() == [2, 7, 7, 4]
    assert report.as_dict() == {
        "rows_in": 4,
        "rows_out": 4,
        "drops": {},
        "fills": {"a": 2, "b": 2},
        "first_rows": {"missing.a+b": [0, 1, 2]},
    }


def test_an_open_int_side_keeps_every_int() -> None:
    above = int(np.iinfo(np.int32).max) + 5  # in an int64 column
    kept, _ = bound([{"family": "range", "column": "k", "min": 0, "max": float("inf")}]).apply(batch(k=[above, -1]), 0)
    assert kept["k"].tolist() == [above]
    with pytest.raises(ConfigError) as caught:
        bound([{"family": "range", "column": "k", "min": float("inf"), "max": 1}])
    assert str(caught.value) == "rules.0.min: an int column's open side is -.inf for min or .inf for max"


# --- Tally: a family drops and fills only through it ---

ROW0 = np.array([True, False, False, False])
OWN = "probe.a+b"


def probe(act: Act, *earlier: tuple[type[RuleFamily[Any]], Rule], columns: tuple[Column, ...] = COLUMNS) -> Batch:
    """A flat batch of four rows through the rules `earlier`, each a family and its parameters, then through a probe
    over `a` and `b` acting as `act`: the surviving rows."""
    family = type("Probe", (Probe,), {"act": staticmethod(act)})
    by_name = {column.name: column for column in columns}
    rules = RuleSet.of(
        [kind(rule, by_name) for kind, rule in (*earlier, (family, Columns(columns=("a", "b"))))], by_name, "source"
    )
    kept, _ = rules.apply(batch(a=[1, 2, 3, 4], b=[1, 2, 3, 4], k=[0, 1, 1, 1]), 0)
    return kept


HIT_SHAPE = ": a hit is a 1-D bool array of the batch's 4 rows"
VALUES_SHAPE = " fills 'a' with values that are neither a scalar nor 1-D of the batch's 4 rows"
DROPPED_OR_FILLED = " drops a row it already dropped or filled"


@pytest.mark.parametrize(
    ("act", "message"),
    [
        (lambda arrays, keep, tally: tally.drop(OWN, np.ones(3, dtype=np.bool_)), HIT_SHAPE),
        (lambda arrays, keep, tally: tally.drop(OWN, np.ones(4, dtype=np.int64)), HIT_SHAPE),
        (lambda arrays, keep, tally: tally.drop(OWN, np.ones((4, 1), dtype=np.bool_)), HIT_SHAPE),
        (lambda arrays, keep, tally: [tally.drop(OWN, ROW0), tally.drop(OWN, ROW0)], DROPPED_OR_FILLED),
        (lambda arrays, keep, tally: [tally.drop(OWN, ROW0), tally.fill("a", ROW0, 0)], " fills a row it dropped"),
        (lambda arrays, keep, tally: [tally.fill("a", ROW0, 0), tally.drop(OWN, ROW0)], DROPPED_OR_FILLED),
        (
            lambda arrays, keep, tally: [tally.fill("a", ROW0, 0), tally.fill("a", ROW0, 5)],
            " fills a row of column 'a' twice",
        ),
        (
            lambda arrays, keep, tally: tally.drop("probe.other", ROW0),
            " drops under 'probe.other', which it does not declare",
        ),
        (lambda arrays, keep, tally: tally.fill("k", ROW0, 0), " fills column 'k', which it does not declare"),
        (
            lambda arrays, keep, tally: tally.fill("a", ROW0, np.zeros(4)),
            " fills 'a' as float64, not its dtype float32",
        ),
        (lambda arrays, keep, tally: tally.fill("a", ROW0, np.zeros((4, 1), dtype=np.float32)), VALUES_SHAPE),
        (lambda arrays, keep, tally: tally.fill("a", ROW0, np.zeros(3, dtype=np.float32)), VALUES_SHAPE),
    ],
)
def test_tally_refuses_a_family_breaking_its_contract(act: Act, message: str) -> None:
    with pytest.raises(ValueError) as caught:
        probe(act)
    assert str(caught.value) == f"rule family 'probe'{message}"


def test_tally_refuses_a_hit_on_a_row_an_earlier_rule_dropped() -> None:
    dropping_row0 = (REGISTRY["range"], RangeRule(column="k", min=1, max=1))
    with pytest.raises(ValueError) as caught:
        probe(lambda arrays, keep, tally: tally.drop(OWN, ~keep), dropping_row0)
    assert str(caught.value) == "rule family 'probe' hits a row an earlier rule dropped"


def test_tally_fills_a_nan_into_a_nullable_float_column_only() -> None:
    columns = (Column(name="a", dtype=Dtype.FLOAT32, role=Role.VALUE), *COLUMNS[1:])  # `a` not nullable
    with pytest.raises(ValueError) as caught:
        probe(lambda arrays, keep, tally: tally.fill("a", ROW0, np.nan), columns=columns)
    assert str(caught.value) == "rule family 'probe' fills a NaN into the non-nullable column 'a'"
    kept = probe(lambda arrays, keep, tally: tally.fill("b", ROW0, np.nan), columns=columns)
    assert np.isnan(kept["b"][0]) and kept["b"][1:].tolist() == [2, 3, 4]


def write_into_mapping(arrays: Mapping[str, NDArray[Any]], keep: Mask, tally: Tally) -> None:
    arrays["a"] = np.zeros(4, dtype=np.float32)  # type: ignore[index]


def write_into_keep(arrays: Mapping[str, NDArray[Any]], keep: Mask, tally: Tally) -> None:
    keep[0] = False


def write_into_filled(arrays: Mapping[str, NDArray[Any]], keep: Mask, tally: Tally) -> None:
    arrays["a"][0] = 9


def fill_row0(arrays: Mapping[str, NDArray[Any]], keep: Mask, tally: Tally) -> None:
    tally.fill("a", ROW0, 0)


@pytest.mark.parametrize(
    ("act", "error"), [(write_into_mapping, TypeError), (write_into_keep, ValueError), (write_into_filled, ValueError)]
)
def test_a_family_changes_nothing_directly(act: Act, error: type[Exception]) -> None:
    filler = type("Filler", (Probe,), {"name": "filler", "act": staticmethod(fill_row0)})
    with pytest.raises(error):
        probe(act, (filler, Columns(column="a")))


# --- build_rules binds each rule once ---


def test_build_rules_binds_each_rule_once(register: Register) -> None:
    labels: list[str] = []

    class Counted(Tagged):
        name = "counted"

        def __init__(self, rule: Labelled, columns: Mapping[str, Column]) -> None:
            super().__init__(rule, columns)
            labels.append(rule.label)

    register(Counted)
    bound([{"family": "counted", "label": "x"}, {"family": "counted", "label": "y"}])
    assert labels == ["x", "y"]


# --- dare's own preprocessing through the package ---


def reading_target(tmp_path: Path, source: Path, columns: tuple[Column, ...]) -> Path:
    """The Reading target over a stations `source`, built as `test_partitions.py` builds one."""
    data = DatasetSection(reader="stations", source=str(source), columns=columns)
    reading = StreamSection(batch_rows=4, prefetch_batches=0)
    target = tmp_path / "reading"
    run_reading(data, reading, target, keys.input_fingerprint(data, reading))
    return target


def keyed_verdicts(keys_: Sequence[int], times: Sequence[int]) -> list[str]:
    """Each row's verdict under a keyed ordering rule, row by row: kept, or dropped as a duplicate of its key's running
    maximum or as below it."""
    maxima: dict[int, int] = {}
    verdicts = []
    for key, time in zip(keys_, times, strict=True):
        maximum = maxima.get(key)
        if maximum is None or time > maximum:
            maxima[key] = time
            verdicts.append("kept")
        else:
            verdicts.append("duplicate" if time == maximum else "out_of_order")
    return verdicts


def test_a_workflows_keyed_rule_runs_through_the_package(tmp_path: Path) -> None:
    source = tmp_path / "source"
    source.mkdir()
    stored = {"s1": ([0, 2, 1, 2, 5], [0, 0, 0, 1, 1]), "s2": ([1, 5, 6], [0, 1, 0])}
    for label, (times, counts) in stored.items():
        np.savez_compressed(
            source / f"{label}{SUFFIX}",
            time_s=np.array(times, dtype=np.int64),
            count=np.array(counts, dtype=np.int32),
            level=np.zeros(len(times), dtype=np.float32),
        )
    columns = tuple(
        column.model_copy(update={"role": Role.KEY}) if column.name == "count" else column for column in STATIONS
    )
    rule = OrderingRule(key="count", time="time_s")
    target = tmp_path / "preprocessing"
    section = PreprocessingSection(batch_rows=2, prefetch_batches=0, ordering=(rule,))
    run_preprocessing(reading_target(tmp_path, source, columns), columns, section, target)
    times = [time for label in ("s1", "s2") for time in stored[label][0]]
    verdicts = keyed_verdicts([count for label in ("s1", "s2") for count in stored[label][1]], times)
    found = [time for batch in open_intermediate(target, columns, 100).batches() for time in batch["time_s"].tolist()]
    assert found == [time for time, verdict in zip(times, verdicts, strict=True) if verdict == "kept"]
    report = json.loads((target / REPORT_FILE).read_text(encoding="utf-8"))
    assert set(report) == FIVE_KEYS
    assert report["drops"] == {f"ordering.count.{kind}": verdicts.count(kind) for kind in ("duplicate", "out_of_order")}


def test_a_failing_rule_in_dares_preprocessing_is_located(tmp_path: Path) -> None:
    source = write_source(tmp_path / "source", {"s1": 5, "s2": 3, "s10": 6})
    reading = reading_target(tmp_path, source, STATIONS)
    failing = RangeRule(column="count", min=0, max=2, on_violation=Violation.FAIL)  # count: the row index modulo 5
    section = PreprocessingSection(batch_rows=4, prefetch_batches=0, range=(failing,))
    target = tmp_path / "preprocessing"
    with pytest.raises(RuleError) as caught:
        run_preprocessing(reading, STATIONS, section, target)
    intermediate = open_intermediate(reading, STATIONS, 4).source
    assert str(caught.value) == f"source={intermediate} partition=s1 batch=0 rows=0-3: rule range.count refuses row 3"
    assert not target.exists()
    assert [path.name for path in tmp_path.iterdir() if TEMP_SUFFIX in path.name] == []
