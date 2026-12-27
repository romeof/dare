"""Configuration validation (criterion 9): every failure happens in `load_workflow`, before any task exists, and names
the source that supplied the offending value and its dotted path."""

import copy
import math
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest
import yaml

from dare.config import _Merged, load_workflow
from dare.errors import ConfigError
from dare.readers.registry import BUILTIN_MODULES
from dare.schema import Workflow

BASE: dict[str, Any] = {
    "dataset": {
        "reader": "hdf5",
        "source": "data.h5",
        "options": {"group": "sensors"},
        "columns": [
            {"name": "time_ns", "dtype": "int64", "role": "time", "unit": "ns"},
            {"name": "sensor_id", "dtype": "int32", "role": "key"},
            {"name": "level", "dtype": "int64", "role": "value"},
            {"name": "flag", "dtype": "bool", "role": "value"},
            {"name": "temperature", "dtype": "float32", "role": "value", "nullable": True},
            {"name": "pressure", "dtype": "float32", "role": "value"},
        ],
    },
    "reading": {"batch_rows": 100, "prefetch_batches": 0},
    "preprocessing": {
        "batch_rows": 100,
        "prefetch_batches": 0,
        "missing": [{"column": "temperature", "action": "fill", "value": 20.5}],
        "range": [{"column": "level", "min": 0, "max": 10}],
        "ordering": [{"key": "sensor_id", "time": "time_ns"}],
    },
    "outputs": {"root": "out"},
}


def write(path: Path, content: object) -> Path:
    path.write_text(yaml.safe_dump(content) if not isinstance(content, str) else content, encoding="utf-8")
    return path


def base(tmp_path: Path, **sections: Any) -> Path:
    """The test base workflow with `sections` replaced, written to `base.yaml`."""
    content = copy.deepcopy(BASE)
    content.update(sections)
    return write(tmp_path / "base.yaml", content)


def with_preprocessing(tmp_path: Path, **families: Any) -> Path:
    return base(tmp_path, preprocessing={**BASE["preprocessing"], **families})


def with_columns(tmp_path: Path, *columns: dict[str, Any]) -> Path:
    return base(tmp_path, dataset={**BASE["dataset"], "columns": list(columns)})


def fails(config: Path, message: str, overlays: list[Path] | None = None, sets: list[str] | None = None) -> None:
    with pytest.raises(ConfigError) as caught:
        load_workflow(config, overlays or [], sets or [])
    assert str(caught.value) == message


def test_base_is_valid(tmp_path: Path) -> None:
    workflow = load_workflow(base(tmp_path), [], [])
    assert isinstance(workflow, Workflow)
    assert workflow.dataset.columns[0].unit == "ns"


def test_unknown_key(tmp_path: Path) -> None:
    config = base(tmp_path, reading={"batch_rows": 100, "prefetch_batches": 0, "batchrows": 5})
    fails(config, f"{config}: reading.batchrows: Extra inputs are not permitted")


def test_unknown_reader_lists_the_registered_names(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Every built-in name, its module loaded or not: here no reader is registered. The names come from
    `BUILTIN_MODULES`, so a new built-in reader needs no edit here (docs/adding-a-format.md)."""
    monkeypatch.setattr("dare.readers.registry.REGISTRY", {})
    config = base(tmp_path, dataset={**BASE["dataset"], "reader": "xlsx", "options": {}})
    names = ", ".join(sorted(BUILTIN_MODULES))
    fails(config, f"{config}: dataset.reader: unknown reader 'xlsx'; registered readers: {names}")


def test_bad_reader_option(tmp_path: Path) -> None:
    config = base(tmp_path, dataset={**BASE["dataset"], "options": {"groop": "sensors"}})
    fails(config, f"{config}: dataset.options.groop: Extra inputs are not permitted")


def test_bad_dtype(tmp_path: Path) -> None:
    columns = copy.deepcopy(BASE["dataset"]["columns"])
    columns[0]["dtype"] = "int128"
    config = with_columns(tmp_path, *columns)
    message = "Input should be 'int64', 'int32', 'float64', 'float32', 'bool' or 'string' (got 'int128': str)"
    fails(config, f"{config}: dataset.columns.0.dtype: {message}")


def test_empty_columns(tmp_path: Path) -> None:
    config = with_columns(tmp_path)
    fails(config, f"{config}: dataset.columns: Tuple should have at least 1 item after validation, not 0")


def test_duplicate_column_name(tmp_path: Path) -> None:
    column = {"name": "time_ns", "dtype": "int64", "role": "time"}
    config = base(tmp_path, dataset={**BASE["dataset"], "columns": [*BASE["dataset"]["columns"], column]})
    fails(config, f"{config}: dataset.columns.6.name: duplicate column name 'time_ns'")


def test_nullable_int_column(tmp_path: Path) -> None:
    columns = copy.deepcopy(BASE["dataset"]["columns"])
    columns[2]["nullable"] = True
    config = base(tmp_path, dataset={**BASE["dataset"], "columns": columns})
    fails(
        config, f"{config}: dataset.columns.2.nullable: only float columns may be nullable: NaN marks a missing value"
    )


def test_rule_on_a_missing_column(tmp_path: Path) -> None:
    config = with_preprocessing(tmp_path, range=[{"column": "voltage", "min": 0, "max": 1}])
    fails(config, f"{config}: preprocessing.range.0.column: unknown column 'voltage'")


def test_fill_without_value(tmp_path: Path) -> None:
    config = with_preprocessing(tmp_path, missing=[{"column": "temperature", "action": "fill"}])
    fails(config, f"{config}: preprocessing.missing.0.value: the fill action needs a value")


def test_value_without_fill(tmp_path: Path) -> None:
    config = with_preprocessing(tmp_path, missing=[{"column": "temperature", "action": "drop", "value": 1.0}])
    fails(config, f"{config}: preprocessing.missing.0.value: only the fill action takes a value, not drop")


def test_fill_value_not_finite_in_the_column_dtype(tmp_path: Path) -> None:
    config = with_preprocessing(tmp_path, missing=[{"column": "temperature", "action": "fill", "value": 1.0e39}])
    fails(config, f"{config}: preprocessing.missing.0.value: fill value 1e+39 is not finite as float32")


def test_missing_rule_on_a_non_nullable_column(tmp_path: Path) -> None:
    config = with_preprocessing(tmp_path, missing=[{"column": "pressure", "action": "drop"}])
    fails(
        config, f"{config}: preprocessing.missing.0.column: missing rules need a nullable float column, not 'pressure'"
    )


def test_range_rule_on_a_bool_column(tmp_path: Path) -> None:
    config = with_preprocessing(tmp_path, range=[{"column": "flag", "min": 0, "max": 1}])
    fails(config, f"{config}: preprocessing.range.0.column: range rules apply only to int and float columns, not bool")


@pytest.mark.parametrize("bound", [5.0, 5.5])
def test_float_bound_on_an_int_column(tmp_path: Path, bound: float) -> None:
    config = with_preprocessing(tmp_path, range=[{"column": "level", "min": bound, "max": 10}])
    message = "int64 column 'level' needs int bounds: a float cannot hold them all"
    fails(config, f"{config}: preprocessing.range.0.min: {message}")


def test_int_bound_outside_the_column_range(tmp_path: Path) -> None:
    config = with_preprocessing(tmp_path, range=[{"column": "level", "min": 0, "max": 2**63}])
    fails(config, f"{config}: preprocessing.range.0.max: bound {2**63} lies outside the int64 range")


def test_nan_bound(tmp_path: Path) -> None:
    config = write(tmp_path / "base.yaml", yaml.safe_dump(BASE).replace("max: 10", "max: .nan"))
    fails(config, f"{config}: preprocessing.range.0.max: a bound cannot be NaN")


def test_min_above_max(tmp_path: Path) -> None:
    config = with_preprocessing(tmp_path, range=[{"column": "temperature", "min": 5, "max": 1.5}])
    fails(config, f"{config}: preprocessing.range.0.max: max 1.5 is below min 5")


def test_bool_bound(tmp_path: Path) -> None:
    config = with_preprocessing(tmp_path, range=[{"column": "temperature", "min": True, "max": 1}])
    message = "Input should be a valid integer; Input should be a valid number (got True: bool)"
    fails(config, f"{config}: preprocessing.range.0.min: {message}")


@pytest.mark.parametrize("value", [True, "1013.25"])
def test_bool_or_string_fill_value(tmp_path: Path, value: object) -> None:
    config = with_preprocessing(tmp_path, missing=[{"column": "temperature", "action": "fill", "value": value}])
    message = f"Input should be a valid integer; Input should be a valid number (got {value!r}: {type(value).__name__})"
    fails(config, f"{config}: preprocessing.missing.0.value: {message}")


@pytest.mark.parametrize(("bound", "value"), [("max", 1.0e39), ("min", -1.0e39)])
def test_finite_float_bound_overflowing_the_column_dtype(tmp_path: Path, bound: str, value: float) -> None:
    """Written by `yaml.safe_dump` as `1.0e+39`, a float: `1.0e39` without the exponent's sign loads as a string."""
    config = with_preprocessing(tmp_path, range=[{"column": "temperature", "min": -40, "max": 85, bound: value}])
    message = f"bound {value!r} overflows float32; use .inf for an open side"
    fails(config, f"{config}: preprocessing.range.0.{bound}: {message}")


def test_infinite_bounds_leave_both_sides_open(tmp_path: Path) -> None:
    config = with_preprocessing(tmp_path, range=[{"column": "temperature", "min": -math.inf, "max": math.inf}])
    (rule,) = load_workflow(config, [], []).preprocessing.range
    assert (rule.min, rule.max) == (-math.inf, math.inf)


def test_two_range_rules_on_one_column(tmp_path: Path) -> None:
    rule = {"column": "level", "min": 0, "max": 10}
    config = with_preprocessing(tmp_path, range=[rule, rule])
    fails(config, f"{config}: preprocessing.range.1.column: a second range rule for 'level'")


def test_two_missing_rules_on_one_column(tmp_path: Path) -> None:
    rule = {"column": "temperature", "action": "keep"}
    config = with_preprocessing(tmp_path, missing=[rule, rule])
    fails(config, f"{config}: preprocessing.missing.1.column: a second missing rule for 'temperature'")


def test_two_ordering_rules_on_one_key(tmp_path: Path) -> None:
    rule = {"key": "sensor_id", "time": "time_ns"}
    config = with_preprocessing(tmp_path, ordering=[rule, rule])
    fails(config, f"{config}: preprocessing.ordering.1.key: a second ordering rule for 'sensor_id'")


def test_ordering_key_and_time_roles(tmp_path: Path) -> None:
    config = with_preprocessing(tmp_path, ordering=[{"key": "level", "time": "time_ns"}])
    fails(config, f"{config}: preprocessing.ordering.0.key: column 'level' needs role key and an int dtype")
    config = with_preprocessing(tmp_path, ordering=[{"key": "sensor_id", "time": "level"}])
    fails(config, f"{config}: preprocessing.ordering.0.time: column 'level' needs role time and dtype int64")


def test_malformed_yaml_overlay_names_its_line_and_column(tmp_path: Path) -> None:
    overlay = write(tmp_path / "overlay.yaml", "reading:\n  batch_rows: [1, 2\n")
    fails(
        base(tmp_path),
        f"{overlay}: YAML syntax error at line 3, column 1: expected ',' or ']', but got '<stream end>'",
        [overlay],
    )


def test_undecodable_file_names_the_file(tmp_path: Path) -> None:
    overlay = tmp_path / "overlay.yaml"
    overlay.write_bytes(b"reading:\n  batch_rows: \xff\xfe\n")
    with pytest.raises(ConfigError) as caught:
        load_workflow(base(tmp_path), [overlay], [])
    assert str(caught.value).startswith(f"{overlay}: YAML error: unacceptable character #x00ff")


def test_fill_value_beyond_float64(tmp_path: Path) -> None:
    config = with_preprocessing(tmp_path, missing=[{"column": "temperature", "action": "fill", "value": 10**400}])
    with pytest.raises(ConfigError) as caught:
        load_workflow(config, [], [])
    assert str(caught.value) == f"{config}: preprocessing.missing.0.value: {10**400!r} overflows float32"


def test_missing_overlay_file(tmp_path: Path) -> None:
    overlay = tmp_path / "absent.yaml"
    fails(base(tmp_path), f"{overlay}: cannot read the file: No such file or directory", [overlay])


@pytest.mark.parametrize(("content", "kind"), [("", "null"), ("- 1\n- 2\n", "list"), ("just text\n", "scalar")])
def test_top_level_must_be_a_mapping(tmp_path: Path, content: str, kind: str) -> None:
    overlay = write(tmp_path / "overlay.yaml", content)
    fails(base(tmp_path), f"{overlay}: the top level must be a mapping, not {kind}", [overlay])


def test_set_through_a_list_names_set_and_the_overlay_route(tmp_path: Path) -> None:
    fails(
        base(tmp_path),
        "--set: preprocessing.range: holds a list, which --set cannot address into; "
        "every rule family is a list: change rules through an overlay",
        sets=["preprocessing.range.0.min=1"],
    )


def test_set_through_a_scalar(tmp_path: Path) -> None:
    fails(
        base(tmp_path),
        "--set: reading.batch_rows: holds a scalar, which --set cannot address into; "
        "every rule family is a list: change rules through an overlay",
        sets=["reading.batch_rows.x=1"],
    )


@pytest.mark.parametrize(
    ("item", "message"),
    [
        ("reading.batch_rows", "--set: expected dotted.key=value, got 'reading.batch_rows'"),
        ("reading.batch_rows=[1]", "--set: reading.batch_rows: the value must be a YAML scalar, not a list"),
        ("reading={batch_rows: 1}", "--set: reading: the value must be a YAML scalar, not a mapping"),
        ("reading.batch_rows=[1", "--set: reading.batch_rows: YAML syntax error at line 1, column 3"),
        ("reading.batch_rows=0", "--set: reading.batch_rows: Input should be greater than 0"),
    ],
)
def test_set_errors(tmp_path: Path, item: str, message: str) -> None:
    with pytest.raises(ConfigError) as caught:
        load_workflow(base(tmp_path), [], [item])
    assert str(caught.value).startswith(message)


@pytest.mark.parametrize(
    ("item", "message"),
    [
        ("outputs.root=no", "--set: outputs.root: Input should be a valid string (got False: bool)"),
        ("reading.batch_rows=1e5", "--set: reading.batch_rows: Input should be a valid integer (got '1e5': str)"),
        (
            "reading.batch_rows=1.0e+5",
            "--set: reading.batch_rows: Input should be a valid integer (got 100000.0: float)",
        ),
    ],
)
def test_set_values_yaml_retypes_are_shown_with_their_type(tmp_path: Path, item: str, message: str) -> None:
    """YAML 1.1 reads `no` as False, `1e5` (no dot, no exponent sign) as a string and `1.0e+5` as a float: the message
    shows what it read."""
    fails(base(tmp_path), message, sets=[item])


def test_a_long_value_shown_is_abbreviated(tmp_path: Path) -> None:
    """A section of the wrong type shows its value abbreviated (`reprlib`), so the error stays one short line."""
    overlay = write(tmp_path / "overlay.yaml", {"reading": list(range(10))})
    message = "Input should be a valid dictionary or instance of StreamSection (got [0, 1, 2, 3, 4, 5, ...]: list)"
    fails(base(tmp_path), f"{overlay}: reading: {message}", [overlay])


def test_set_reads_a_leading_zero_as_octal(tmp_path: Path) -> None:
    assert load_workflow(base(tmp_path), [], ["reading.batch_rows=010"]).reading.batch_rows == 8


def test_error_in_an_overlay_names_the_overlay(tmp_path: Path) -> None:
    overlay = write(tmp_path / "overlay.yaml", {"reading": {"prefetch_batches": -1}})
    fails(base(tmp_path), f"{overlay}: reading.prefetch_batches: Input should be greater than or equal to 0", [overlay])


def test_cross_field_error_from_an_overlay_names_the_overlay(tmp_path: Path) -> None:
    """The Workflow validator's own `ConfigError` keeps its dotted path through Pydantic and is re-labelled with the
    overlay's name; a change in Pydantic's propagation of validator errors fails here."""
    overlay = write(
        tmp_path / "overlay.yaml", {"preprocessing": {"range": [{"column": "voltage", "min": 0, "max": 1}]}}
    )
    fails(base(tmp_path), f"{overlay}: preprocessing.range.0.column: unknown column 'voltage'", [overlay])


def test_reader_errors_name_three_origins(tmp_path: Path) -> None:
    overlay = write(tmp_path / "overlay.yaml", {"dataset": {"reader": "xlsx"}})
    with pytest.raises(ConfigError) as caught:
        load_workflow(base(tmp_path), [overlay], [])
    assert str(caught.value).startswith(f"{overlay}: dataset.reader: unknown reader 'xlsx'")

    overlay = write(tmp_path / "overlay.yaml", {"dataset": {"options": {"groop": "x"}}})
    fails(base(tmp_path), f"{overlay}: dataset.options.groop: Extra inputs are not permitted", [overlay])

    root = write(tmp_path / "root.yaml", {"dataset": {"reader": "root", "options": {}}})
    config = base(tmp_path, dataset={**BASE["dataset"], "options": {}})
    fails(config, "merged config: dataset.options.tree: Field required", [root])


def test_misspelled_section_given_as_a_mapping_names_the_overlay(tmp_path: Path) -> None:
    overlay = write(tmp_path / "overlay.yaml", {"loging": {"level": "DEBUG"}})
    fails(base(tmp_path), f"{overlay}: loging: Extra inputs are not permitted", [overlay])


def test_node_whose_kind_changes_keeps_no_stale_origin(tmp_path: Path) -> None:
    """The base sets `dataset.options: null`; the overlay replaces it with an empty mapping for the root reader, so the
    missing `tree` was supplied by no file: the merged config is named, never the base."""
    config = base(tmp_path, dataset={**BASE["dataset"], "options": None})
    overlay = write(tmp_path / "overlay.yaml", {"dataset": {"reader": "root", "options": {}}})
    fails(config, "merged config: dataset.options.tree: Field required", [overlay])


def test_missing_key_names_the_merged_config(tmp_path: Path) -> None:
    content = copy.deepcopy(BASE)
    del content["dataset"]["source"]
    config = write(tmp_path / "base.yaml", content)
    fails(config, "merged config: dataset.source: Field required")


def test_a_dataset_without_columns_names_the_merged_config(tmp_path: Path) -> None:
    """DARE's own dataset keeps its contract required: only a project's `attrs` resource may omit it."""
    content = copy.deepcopy(BASE)
    del content["dataset"]["columns"]
    fails(write(tmp_path / "base.yaml", content), "merged config: dataset.columns: Field required")


def merged(layers: Mapping[str, dict[str, Any]]) -> _Merged:
    """`layers`, a mapping of each source to its content, merged in order; a mapping one of them holds at several places
    is shared there, as a YAML anchor shares it."""
    config = _Merged()
    for source, content in layers.items():
        config.merge(content, source)
    return config


def assert_located(config: _Merged, sources: Mapping[str, str]) -> None:
    """An error at each path of `sources` names its source."""
    assert {path: config.locate(ConfigError(path, "refused")).source for path in sources} == sources


def test_every_alias_of_a_shared_mapping_names_the_overlay_that_changed_one() -> None:
    shared = {"reader": "basins"}
    config = merged(
        {
            "base.yaml": {"inputs": {"gauges": shared, "spare": shared, "readings": {"reader": "basins"}}},
            "overlay.yaml": {"inputs": {"spare": {"reader": "absent"}}},
        }
    )
    assert_located(
        config,
        {
            "inputs.gauges.reader": "overlay.yaml",
            "inputs.spare.reader": "overlay.yaml",
            "inputs.readings.reader": "base.yaml",
        },
    )


def test_a_list_item_an_alias_changed_names_the_overlay_and_its_list_the_base() -> None:
    item = {"name": "a"}
    config = merged(
        {
            "base.yaml": {"templates": {"day": item}, "steps": [item, {"name": "b"}, {"parts": [item]}]},
            "overlay.yaml": {"templates": {"day": {"nullable": True}}},
        }
    )
    assert_located(
        config,
        {
            "steps.0.nullable": "overlay.yaml",
            "steps.0": "overlay.yaml",
            "steps.2.parts": "overlay.yaml",  # a list inside an item, above a changed entry, records no source
            "steps.0.name": "base.yaml",
            "steps.1": "base.yaml",
            "steps": "base.yaml",
        },
    )


def test_an_anchored_mapping_merged_over_two_mappings_shares_only_what_it_adds() -> None:
    added = {"sub": {"y": 1}}
    config = merged(
        {
            "base.yaml": {"a": {"x": 1}, "b": {"x": 2}},
            "first.yaml": {"a": added, "b": added},
            "second.yaml": {"b": {"sub": {"y": 5}}},
        }
    )
    assert config.data["a"] is not config.data["b"]
    assert config.data["a"]["sub"] is config.data["b"]["sub"]
    assert_located(config, {"a.sub.y": "second.yaml", "b.sub.y": "second.yaml", "a.x": "base.yaml"})


@pytest.mark.parametrize(
    ("changes", "walks"),
    [
        ({"reader": "absent", "source": "x", "access": "table"}, 1),
        ({"reader": "absent", "options": {"a": 2, "b": 3}, "access": "table"}, 3),  # again after the merge below
    ],
    ids=["one-mapping", "a-mapping-below"],
)
def test_the_merged_data_is_walked_once_per_changed_mapping(changes: dict[str, Any], walks: int) -> None:
    """The walk finds the places of a changed mapping: taken per key, it makes an overlay's cost grow with the size of
    the configuration times the keys changed."""
    seen = []

    class Walked(dict[str, Any]):
        """A mapping beside the changed one, which every walk goes through."""

        def items(self) -> Any:
            seen.append(self)
            return super().items()

    config = merged({"base.yaml": {"inputs": {"gauges": {"options": {"a": 1}}, "spare": Walked(reader="basins")}}})
    seen.clear()
    config.merge({"inputs": {"gauges": changes}}, "overlay.yaml")
    assert len(seen) == walks


def test_a_place_a_mapping_loses_while_it_merges_names_no_source() -> None:
    """`task` sits in the list its `shared` holds too, until the overlay empties that list between two changes of
    `task`: the second is recorded where `task` still sits."""
    shared: dict[str, Any] = {}
    task = {"shared": shared}
    shared["steps"] = [task]
    config = merged(
        {
            "base.yaml": {"task": task, "shared": shared},
            "overlay.yaml": {"task": {"first": 1, "shared": {"steps": {}}, "last": 2}},
        }
    )
    assert config.data["shared"] == {"steps": {}}
    assert_located(config, {"task.first": "overlay.yaml", "task.last": "overlay.yaml", "shared.steps": "merged config"})


def test_a_mapping_holding_itself_through_a_list_is_merged() -> None:
    """The walk for the places of `beside` goes through `node`, and ends."""
    node: dict[str, Any] = {"size": 1}
    node["parts"] = [node]
    config = merged(
        {
            "base.yaml": {"node": node, "beside": {"size": 1}},
            "overlay.yaml": {"node": {"size": 2}, "beside": {"size": 2}},
        }
    )
    assert_located(config, {"node.size": "overlay.yaml", "node.parts": "base.yaml", "beside.size": "overlay.yaml"})


@pytest.mark.parametrize(
    ("base", "overlay", "path", "source"),
    [
        ({"": 5, "x": 1}, {"x": 2}, "", "base.yaml"),
        ({"a": 1}, {"a.b": {"c": 1}}, "a.b", "overlay.yaml"),
    ],
    ids=["an-empty-root-key", "a-key-holding-a-dot"],
)
def test_an_error_at_a_key_names_the_file_that_wrote_the_key(
    base: dict[str, Any], overlay: dict[str, Any], path: str, source: str
) -> None:
    assert_located(merged({"base.yaml": base, "overlay.yaml": overlay}), {path: source})


def test_overlays_merge_mappings_and_replace_lists_in_order(tmp_path: Path) -> None:
    first = write(tmp_path / "first.yaml", {"reading": {"batch_rows": 7}, "preprocessing": {"range": []}})
    second = write(tmp_path / "second.yaml", {"reading": {"prefetch_batches": 2}, "outputs": {"root": "elsewhere"}})
    workflow = load_workflow(base(tmp_path), [first, second], [])
    assert (workflow.reading.batch_rows, workflow.reading.prefetch_batches) == (7, 2)
    assert workflow.preprocessing.range == ()
    assert workflow.preprocessing.ordering == workflow.preprocessing.ordering[:1]
    assert workflow.outputs.root == "elsewhere"
    assert workflow.dataset.options == {"group": "sensors"}


def test_set_parses_yaml_scalars_and_applies_after_overlays(tmp_path: Path) -> None:
    overlay = write(tmp_path / "overlay.yaml", {"reading": {"batch_rows": 7}})
    sets = ["reading.batch_rows=9", "outputs.root=C:/data/out", "logging.level=DEBUG", "dataset.options.group=g2"]
    workflow = load_workflow(base(tmp_path), [overlay], sets)
    assert workflow.reading.batch_rows == 9
    assert workflow.outputs.root == "C:/data/out"
    assert workflow.logging.level == "DEBUG"
    assert workflow.dataset.options == {"group": "g2"}


def test_set_creates_missing_intermediate_mappings(tmp_path: Path) -> None:
    content = copy.deepcopy(BASE)
    del content["dataset"]["options"]
    workflow = load_workflow(write(tmp_path / "base.yaml", content), [], ["dataset.options.group=g3"])
    assert workflow.dataset.options == {"group": "g3"}
