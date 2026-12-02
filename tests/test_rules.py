"""The preprocessing rules on hand-made batches (criteria 4 and 15): each family, their interplay, int64 exactness, the
report bounds, and the ordering rule against a per-row reference over many keys and batches."""

from typing import Any

import numpy as np
from numpy.typing import NDArray

from dare.contract import Batch
from dare.rules import RuleReport, RuleSet
from dare.schema import Column, Dtype, MissingAction, MissingRule, OrderingRule, PreprocessingSection, RangeRule, Role

COLUMNS = (
    Column(name="time_ns", dtype=Dtype.INT64, role=Role.TIME),
    Column(name="sensor_id", dtype=Dtype.INT32, role=Role.KEY),
    Column(name="temperature", dtype=Dtype.FLOAT32, role=Role.VALUE, nullable=True),
    Column(name="level", dtype=Dtype.INT64, role=Role.VALUE),
)
ORDERING = OrderingRule(key="sensor_id", time="time_ns")
DUPLICATE = "ordering.sensor_id.duplicate"
OUT_OF_ORDER = "ordering.sensor_id.out_of_order"


def section(
    missing: tuple[MissingRule, ...] = (), range: tuple[RangeRule, ...] = (), ordering: tuple[OrderingRule, ...] = ()
) -> PreprocessingSection:
    return PreprocessingSection(batch_rows=100, prefetch_batches=0, missing=missing, range=range, ordering=ordering)


def batch(times: list[int], keys: list[int] | None = None, temperature: list[float] | None = None) -> Batch:
    rows = len(times)
    return Batch(
        {
            "time_ns": np.array(times, dtype=np.int64),
            "sensor_id": np.array(keys if keys is not None else [0] * rows, dtype=np.int32),
            "temperature": np.array(temperature if temperature is not None else [20.0] * rows, dtype=np.float32),
            "level": np.arange(rows, dtype=np.int64),
        }
    )


def run(
    preprocessing: PreprocessingSection, batches: list[Batch], columns: tuple[Column, ...] = COLUMNS
) -> tuple[dict[str, NDArray[Any]], dict[str, Any]]:
    """Every batch through one rule set; the surviving rows concatenated, and the report."""
    rules = RuleSet(preprocessing, columns)
    report = RuleReport(rules)
    kept: list[Batch] = []
    offset = 0
    for item in batches:
        cleaned, counts = rules.apply(item, offset)
        report.add(counts)
        kept.append(cleaned)
        offset += item.rows
    rows = {name: np.concatenate([part[name] for part in kept]) for name in kept[0]}
    return rows, report.as_dict()


def test_nan_passes_the_range_rule() -> None:
    rows, report = run(
        section(range=(RangeRule(column="temperature", min=-40, max=85),)), [batch([0, 1], temperature=[np.nan, 90.0])]
    )
    assert np.isnan(rows["temperature"]).tolist() == [True]
    assert report["drops"] == {"range.temperature": 1}
    assert report["first_rows"] == {"range.temperature": [1]}


def test_stored_infinities_against_finite_and_open_bounds() -> None:
    """Bounds of +-1e38 drop a stored +inf and -inf; `.inf` bounds keep them."""
    data = [batch([0, 1, 2], temperature=[np.inf, 20.0, -np.inf])]
    rows, report = run(section(range=(RangeRule(column="temperature", min=-1e38, max=1e38),)), data)
    assert rows["temperature"].tolist() == [20.0]
    assert report["drops"] == {"range.temperature": 2}
    assert report["first_rows"] == {"range.temperature": [0, 2]}
    rows, report = run(section(range=(RangeRule(column="temperature", min=-np.inf, max=np.inf),)), data)
    assert rows["temperature"].tolist() == [np.inf, 20.0, -np.inf]
    assert report["drops"] == {"range.temperature": 0}


def test_int64_bound_beyond_float_precision_is_exact() -> None:
    """A float64 bound would round 2**53 + 1 to 2**53 and keep both rows."""
    rules = RuleSet(section(range=(RangeRule(column="level", min=2**53 + 1, max=2**62),)), COLUMNS)
    data = batch([0, 1])
    level = np.array([2**53, 2**53 + 1], dtype=np.int64)
    cleaned, counts = rules.apply(Batch({**data, "level": level}), 0)
    assert cleaned["level"].tolist() == [2**53 + 1]
    assert counts.drops == {"range.level": 1}


def test_drop_fill_and_keep_actions() -> None:
    missing = (MissingRule(column="temperature", action=MissingAction.FILL, value=1.5),)
    rows, report = run(section(missing=missing), [batch([0, 1, 2], temperature=[np.nan, 20.0, np.nan])])
    assert rows["temperature"].tolist() == [1.5, 20.0, 1.5]
    assert rows["temperature"].dtype == np.float32
    assert report["fills"] == {"temperature": 2}
    assert report["first_rows"] == {"missing.temperature": [0, 2]}

    rows, report = run(
        section(missing=(MissingRule(column="temperature", action=MissingAction.DROP),)),
        [batch([0, 1], temperature=[np.nan, 2.0])],
    )
    assert rows["time_ns"].tolist() == [1]
    assert report["drops"] == {"missing.temperature": 1}

    rows, report = run(
        section(missing=(MissingRule(column="temperature", action=MissingAction.KEEP),)),
        [batch([0, 1], temperature=[np.nan, 2.0])],
    )
    assert rows["time_ns"].tolist() == [0, 1]
    assert report == {"rows_in": 2, "rows_out": 2, "drops": {}, "fills": {}, "first_rows": {}}


def test_fill_then_range() -> None:
    """A filled value is seen by the range rule, which drops it and is credited with the drop."""
    preprocessing = section(
        missing=(MissingRule(column="temperature", action=MissingAction.FILL, value=2000.0),),
        range=(RangeRule(column="temperature", min=-40, max=85),),
    )
    rows, report = run(preprocessing, [batch([0, 1], temperature=[np.nan, 20.0])])
    assert rows["time_ns"].tolist() == [1]
    assert report["fills"] == {"temperature": 1}
    assert report["drops"] == {"range.temperature": 1}
    assert report["first_rows"] == {"missing.temperature": [0], "range.temperature": [0]}


def test_row_dropped_by_an_earlier_rule_does_not_move_the_maximum() -> None:
    """Row 2 (time 5) is out of range; row 3 (time 2) is then compared with 1, not 5, and kept."""
    preprocessing = section(range=(RangeRule(column="temperature", min=-40, max=85),), ordering=(ORDERING,))
    rows, report = run(preprocessing, [batch([0, 1, 5, 2], temperature=[20.0, 20.0, 99.0, 20.0])])
    assert rows["time_ns"].tolist() == [0, 1, 2]
    assert report["drops"] == {"range.temperature": 1, DUPLICATE: 0, OUT_OF_ORDER: 0}


def test_two_ordering_rules_each_keep_their_own_maximum() -> None:
    """Rows (time, k1, k2) = (10, 0, 0), (5, 1, 0), (3, 1, 1), rules on k1 then k2: row 1 is kept by k1, raising k1's
    maximum for key 1 to 5, then dropped by k2; row 2 is then out of order for k1. Only time 10 survives."""
    columns = (
        Column(name="time_ns", dtype=Dtype.INT64, role=Role.TIME),
        Column(name="k1", dtype=Dtype.INT32, role=Role.KEY),
        Column(name="k2", dtype=Dtype.INT32, role=Role.KEY),
    )
    rules = (OrderingRule(key="k1", time="time_ns"), OrderingRule(key="k2", time="time_ns"))
    data = Batch(
        {
            "time_ns": np.array([10, 5, 3], dtype=np.int64),
            "k1": np.array([0, 1, 1], dtype=np.int32),
            "k2": np.array([0, 0, 1], dtype=np.int32),
        }
    )
    rows, report = run(section(ordering=rules), [data], columns)
    assert rows["time_ns"].tolist() == [10]
    assert report["drops"] == {
        "ordering.k1.duplicate": 0,
        "ordering.k1.out_of_order": 1,
        "ordering.k2.duplicate": 0,
        "ordering.k2.out_of_order": 1,
    }
    assert report["first_rows"] == {"ordering.k1.out_of_order": [2], "ordering.k2.out_of_order": [1]}


def test_first_rows_are_capped_and_global() -> None:
    preprocessing = section(missing=(MissingRule(column="temperature", action=MissingAction.DROP),))
    first = batch(list(range(8)), temperature=[np.nan] * 6 + [1.0, 1.0])
    second = batch(list(range(8, 30)), temperature=[1.0] * 3 + [np.nan] * 19)
    _, report = run(preprocessing, [first, second])
    assert report["drops"] == {"missing.temperature": 25}
    assert report["first_rows"]["missing.temperature"] == [0, 1, 2, 3, 4, 5, 11, 12, 13, 14]


def test_unseen_key_first_row_is_never_flagged() -> None:
    first = batch([10, 11], keys=[0, 0])
    second = batch([5, 5, 12], keys=[1, 1, 0])
    rows, report = run(section(ordering=(ORDERING,)), [first, second])
    assert rows["time_ns"].tolist() == [10, 11, 5, 12]
    assert report["drops"] == {DUPLICATE: 1, OUT_OF_ORDER: 0}
    assert report["first_rows"] == {DUPLICATE: [3]}


def test_batch_size_invariance_dry_run() -> None:
    """Times [0, 1, 2, 2, 3, 1, 4] on one key: index 3 duplicate, index 5 out of order, whole or in batches of 3."""
    times = [0, 1, 2, 2, 3, 1, 4]
    whole_rows, whole = run(section(ordering=(ORDERING,)), [batch(times)])
    parts_rows, parts = run(section(ordering=(ORDERING,)), [batch(times[:3]), batch(times[3:6]), batch(times[6:])])
    assert whole == parts
    assert whole["first_rows"] == {DUPLICATE: [3], OUT_OF_ORDER: [5]}
    assert whole_rows["time_ns"].tolist() == parts_rows["time_ns"].tolist() == [0, 1, 2, 3, 4]


def test_int64_times_beyond_float_precision() -> None:
    """A float64 maximum rounds all four times to 2**62 and flags rows 1 to 3 as duplicates."""
    times = [2**62, 2**62 + 1, 2**62 + 1, 2**62 - 1]
    rows, report = run(section(ordering=(ORDERING,)), [batch(times[:2]), batch(times[2:])])
    assert rows["time_ns"].tolist() == times[:2]
    assert report["first_rows"] == {DUPLICATE: [2], OUT_OF_ORDER: [3]}


def test_many_interleaved_keys_match_a_per_row_reference() -> None:
    rng = np.random.default_rng(3)
    size = 3000
    keys = rng.integers(0, 37, size).tolist()
    times = rng.integers(0, 400, size).tolist()
    expected = reference(keys, times)
    cuts = [0, *sorted(rng.choice(np.arange(1, size), 9, replace=False).tolist()), size]
    batches = [batch(times[a:b], keys[a:b]) for a, b in zip(cuts, cuts[1:], strict=False)]
    rows, report = run(section(ordering=(ORDERING,)), batches)
    flagged = {rule: [row for row, flag in enumerate(expected) if flag == rule] for rule in (DUPLICATE, OUT_OF_ORDER)}
    assert report["drops"] == {rule: len(found) for rule, found in flagged.items()}
    assert report["first_rows"] == {rule: found[:10] for rule, found in flagged.items() if found}
    kept = [row for row, flag in enumerate(expected) if flag is None]
    assert rows["time_ns"].tolist() == [times[row] for row in kept]
    assert rows["sensor_id"].tolist() == [keys[row] for row in kept]


def reference(keys: list[int], times: list[int]) -> list[str | None]:
    """The ordering rule one row at a time: a key's first row is never compared."""
    maxima: dict[int, int] = {}
    flags: list[str | None] = []
    for key, time in zip(keys, times, strict=True):
        if key in maxima and time == maxima[key]:
            flags.append(DUPLICATE)
        elif key in maxima and time < maxima[key]:
            flags.append(OUT_OF_ORDER)
        else:
            flags.append(None)
            maxima[key] = time
    return flags


def test_report_lists_every_dropping_rule_and_fill_column_with_zero_counts() -> None:
    preprocessing = section(
        missing=(MissingRule(column="temperature", action=MissingAction.DROP),),
        range=(RangeRule(column="level", min=0, max=10),),
        ordering=(ORDERING,),
    )
    _, report = run(preprocessing, [batch([0, 1, 2])])
    assert report["drops"] == {"missing.temperature": 0, "range.level": 0, DUPLICATE: 0, OUT_OF_ORDER: 0}
    assert report["fills"] == {}
    assert report["first_rows"] == {}
