"""Partitions: the listing, its refusals and the class that accepts an empty one, natural order, re-reads on demand in
this process and in a spawned one, re-batching at label changes, the index of dare's own targets and every refusal of
dare's target reader, the upstream link of a project key, declared widenings and conversions, and manifests written
before partitions existed."""

import importlib
import json
import multiprocessing
import re
from collections.abc import Callable, Generator, Iterable
from pathlib import Path
from typing import Any

import numpy as np
import pytest
from basins import BasinsReader, write_archive
from helpers import LoadExample, Register, assert_same_arrays
from numpy.typing import NDArray
from stations import (
    COLUMNS,
    SECTION,
    SUFFIX,
    TASK,
    StationsConsumer,
    StationsReader,
    StationsSection,
    StationsWorkflow,
    read_in_child,
    run_task,
    write_source,
)

from dare import keys
from dare.constants import FLAT_PARTITION, INDEX_FILE, MANIFEST_FILE, REPORT_FILE
from dare.contract import Batch
from dare.errors import ConfigError, ContractError, Location, ReaderError, TargetError
from dare.provenance import read_manifest
from dare.readers import REGISTRY, Reader, build_reader, register_reader
from dare.readers.base import NoOptions, PartitionedReader, SingleFileReader
from dare.readers.registry import BUILTIN_MODULES
from dare.schema import DatasetSection, MissingAction, MissingRule, OutputsSection, PreprocessingSection, StreamSection
from dare.stages import run_preprocessing, run_reading
from dare.storage import DATA_DIR, PartitionIndex, open_intermediate
from dare.streaming import rebatch

BATCH_ROWS = 4
LENGTHS = {"s1": 5, "s2": 3, "s10": 6}  # no length a multiple of the batch size
LABELS = ("s1", "s2", "s10")
CHILD_TIMEOUT_S = 60  # a spawned interpreter imports NumPy and dare before it reads

type Unit = tuple[str, dict[str, NDArray[Any]]]


def dataset(source: Path) -> DatasetSection:
    return DatasetSection(reader="stations", source=str(source), columns=COLUMNS)


def stations(source: Path) -> Reader:
    return build_reader(dataset(source), BATCH_ROWS)


def units(batches: Iterable[Batch]) -> list[Unit]:
    return [(batch.partition, dict(batch)) for batch in batches]


def assert_same_units(found: list[Unit], expected: list[Unit]) -> None:
    assert [label for label, _ in found] == [label for label, _ in expected]
    for (_, arrays), (_, wanted) in zip(found, expected, strict=True):
        assert_same_arrays(arrays, wanted)


def concatenated(batches: Iterable[Batch]) -> dict[str, NDArray[Any]]:
    found = list(batches)
    return {
        column.name: np.concatenate([batch[column.name] for batch in found])
        if found
        else np.empty(0, column.numpy_dtype)
        for column in COLUMNS
    }


def source_partition(source: Path, label: str) -> dict[str, NDArray[Any]]:
    """The partition `label` of a stations source as the contract reads it: `count` widened to int64."""
    with np.load(source / f"{label}{SUFFIX}") as archive:
        return {"time_s": archive["time_s"], "count": archive["count"].astype(np.int64), "level": archive["level"]}


def build_targets(tmp_path: Path, lengths: dict[str, int], drop_missing: bool = False) -> tuple[Path, Path, Path]:
    """A stations source of `lengths`, its Reading target and the Preprocessing target over it."""
    source = write_source(tmp_path / "source", lengths)
    rules = (MissingRule(column="level", action=MissingAction.DROP),) if drop_missing else ()
    return source, *build_over(dataset(source), tmp_path, rules)


def build_over(data: DatasetSection, tmp_path: Path, missing: tuple[MissingRule, ...] = ()) -> tuple[Path, Path]:
    """The Reading target of `data` and the Preprocessing target over it."""
    reading = StreamSection(batch_rows=BATCH_ROWS, prefetch_batches=0)
    reading_dir = tmp_path / "reading"
    run_reading(data, reading, reading_dir, keys.input_fingerprint(data, reading))
    section = PreprocessingSection(batch_rows=BATCH_ROWS, prefetch_batches=0, missing=missing)
    preprocessing_dir = tmp_path / "preprocessing"
    run_preprocessing(reading_dir, COLUMNS, section, preprocessing_dir)
    return reading_dir, preprocessing_dir


def index_entries(target: Path) -> list[dict[str, Any]]:
    entries: list[dict[str, Any]] = json.loads((target / INDEX_FILE).read_text(encoding="utf-8"))["partitions"]
    return entries


def rewrite(path: Path, change: Callable[[dict[str, Any]], object]) -> None:
    """`path`'s JSON object changed in place by `change`."""
    data = json.loads(path.read_text(encoding="utf-8"))
    change(data)
    path.write_text(json.dumps(data), encoding="utf-8")


def labelled(*parts: tuple[str, int]) -> Generator[Batch, None, None]:
    """One batch per `(label, rows)`, `time_s` counting the rows across them."""
    start = 0
    for label, rows in parts:
        yield Batch({"time_s": np.arange(start, start + rows)}, label)
        start += rows


def listing_reader(listing: Callable[[], Any]) -> Reader:
    """A partitioned reader whose listing is `listing()`; it reads no unit."""

    class Listing(PartitionedReader):
        name = "listing"

        def _find(self) -> list[Path]:
            return [Path(self.source)]

        def _partitions(self) -> tuple[str, ...]:
            labels: tuple[str, ...] = listing()
            return labels

        def _iter_partition(self, label: str) -> Generator[dict[str, NDArray[Any]], None, None]:
            yield from ()

    return Listing("source", NoOptions(), COLUMNS, BATCH_ROWS)


def refused_listing() -> Any:
    raise PermissionError("listing denied")


@pytest.mark.parametrize(
    ("listing", "message"),
    [
        (lambda: ("a", "a"), "partition label 'a' is listed twice"),
        (lambda: (), "no partition to read"),
        (lambda: ("a", 1), "partition label 1 is not a string (got int)"),
        (refused_listing, "cannot list the partitions: PermissionError: listing denied"),
    ],
)
def test_a_bad_listing_is_a_located_reader_error(listing: Callable[[], Any], message: str) -> None:
    reader = listing_reader(listing)
    calls: list[Callable[[], object]] = [
        reader.partitions,
        lambda: reader.read_partition("a"),
        lambda: list(reader.batches()),
    ]
    for call in calls:
        with pytest.raises(ReaderError) as caught:
            call()
        assert caught.value.location == Location("source", 0, 0)
        assert caught.value.message == message


@pytest.mark.parametrize(
    "declare",
    [
        lambda reader: setattr(type(reader), "ACCEPTS_EMPTY_LISTING", property(lambda self: True)),
        lambda reader: setattr(reader, "ACCEPTS_EMPTY_LISTING", True),
    ],
    ids=["property", "instance"],
)
def test_only_the_class_accepts_an_empty_listing(declare: Callable[[Reader], None]) -> None:
    """A property could read an option and an instance be set from one, so neither counts: no configuration accepts an
    empty listing."""
    reader = listing_reader(lambda: ())
    declare(reader)
    with pytest.raises(ReaderError) as caught:
        reader.partitions()
    assert caught.value.message == "no partition to read"
    type(reader).ACCEPTS_EMPTY_LISTING = True
    assert reader.partitions() == ()


def test_no_builtin_accepts_an_empty_listing() -> None:
    for name, module in BUILTIN_MODULES.items():
        importlib.import_module(module)
        assert REGISTRY[name].ACCEPTS_EMPTY_LISTING is False, name


@pytest.mark.parametrize(
    ("method", "named"),
    [
        ("_iter_raw", "PartitionedReader._iter_raw"),
        ("partitions", "Reader.partitions"),
        ("read_partition", "Reader.read_partition"),
        ("_listed", "Reader._listed"),
        ("_validated", "Reader._validated"),
    ],
)
def test_an_override_of_a_partition_final_is_refused(method: str, named: str) -> None:
    override = type("Override", (StationsReader,), {"name": "override", method: lambda self, *args: ()})
    with pytest.raises(ValueError, match=rf"^Override must not override the final method\(s\) {named}$"):
        register_reader(override)


@pytest.mark.parametrize("hook", ["_partitions", "_iter_partition"])
def test_a_flat_reader_overriding_a_partition_hook_is_refused(hook: str) -> None:
    flat = type("Flat", (SingleFileReader,), {"name": "flat", hook: lambda self, *args: ()})
    with pytest.raises(ValueError, match=rf"^Flat overrides Reader\.{hook}: a partitioned reader derives from "):
        register_reader(flat)


def test_the_upstream_key_links_a_project_task(tmp_path: Path) -> None:
    out = tmp_path / "out"
    root = StationsWorkflow(
        dataset=dataset(write_source(tmp_path / "source", LENGTHS)),
        stream=StreamSection(batch_rows=BATCH_ROWS, prefetch_batches=0),
        outputs=OutputsSection(root=str(out)),
        stations=StationsSection(threshold=3),
    )
    sections = {SECTION: root.stations}
    first = run_task(root, StationsConsumer())
    fingerprint = keys.input_fingerprint(root.dataset, root.stream)
    assert first.key == keys.task_key(root.dataset, root.stream, fingerprint, sections)
    # A task without a section of its own: a key of its own, distinct from Reading's over the same parts.
    bare = keys.task_key(root.dataset, root.stream, fingerprint, {})
    assert bare == keys.task_key(root.dataset, root.stream, fingerprint, {})
    assert len({bare, first.key, keys.reading_key(root.dataset, root.stream, fingerprint)}) == 3

    upstream = keys.target_dir(out, TASK, first.key)
    second_dataset = dataset(upstream)
    second = run_task(
        root.model_copy(update={"dataset": second_dataset}), StationsConsumer(), task="copy", upstream=upstream
    )
    assert second.key == keys.task_key(second_dataset, root.stream, read_manifest(upstream).key, sections)
    # The dataset section held fixed, its source naming no key: the upstream key is the only change.
    held = dataset(Path("upstream"))
    assert keys.task_key(held, root.stream, "k1", sections) != keys.task_key(held, root.stream, "k2", sections)


@pytest.mark.parametrize("name", ["level", "absent"])
def test_a_widening_of_no_int_column_is_refused(tmp_path: Path, register: Register, name: str) -> None:
    register(type("Widening", (StationsReader,), {"name": "widening", "widened": lambda self: frozenset({name})}))
    with pytest.raises(ConfigError) as caught:
        build_reader(DatasetSection(reader="widening", source=str(tmp_path), columns=COLUMNS), BATCH_ROWS)
    assert (
        str(caught.value)
        == f"dataset.columns: the reader declares {name!r} widened, which is no int column of the contract"
    )


@pytest.mark.parametrize(
    ("name", "refusal"),
    [("absent", "converted, which is no column of the contract"), ("count", "both widened and converted")],
)
def test_a_conversion_the_contract_cannot_hold_is_refused(
    tmp_path: Path, register: Register, name: str, refusal: str
) -> None:
    """The sample's reader already declares `count` widened."""
    register(type("Converting", (StationsReader,), {"name": "converting", "converted": lambda self: frozenset({name})}))
    with pytest.raises(ConfigError) as caught:
        build_reader(DatasetSection(reader="converting", source=str(tmp_path), columns=COLUMNS), BATCH_ROWS)
    assert str(caught.value) == f"dataset.columns: the reader declares {name!r} {refusal}"


def test_the_stream_reads_the_partitions_in_natural_order(tmp_path: Path) -> None:
    reader = stations(write_source(tmp_path / "source", {"s10": 6, "s2": 3, "s1": 5}))
    assert reader.partitions() == LABELS
    assert [batch.partition for batch in reader.batches()] == list(LABELS)  # one unit per archive


def test_a_flat_source_is_one_partition(load_example: LoadExample) -> None:
    reader = build_reader(load_example("hdf5").dataset, 1000)
    assert reader.partitions() == (FLAT_PARTITION,)
    streamed = units(reader.batches())
    assert {label for label, _ in streamed} == {FLAT_PARTITION}
    assert_same_units(units(reader.read_partition(FLAT_PARTITION)), streamed)


def test_read_partition_refuses_an_unlisted_label(tmp_path: Path) -> None:
    reader = stations(write_source(tmp_path / "source", LENGTHS))
    with pytest.raises(ReaderError, match=r"no partition 's3' in the source$") as caught:
        reader.read_partition("s3")  # raised by the call, before any iteration
    assert caught.value.location == Location(reader.source, 0, 0)


def test_read_partition_gives_the_streamed_units(tmp_path: Path) -> None:
    reader = stations(write_source(tmp_path / "source", {"s1": 5, "s2": 0, "s10": 6}))
    streamed = units(reader.batches())
    assert [(label, len(arrays["time_s"])) for label, arrays in streamed] == [("s1", 5), ("s2", 0), ("s10", 6)]
    for label in reader.partitions():
        expected = [unit for unit in streamed if unit[0] == label]
        assert_same_units(units(reader.read_partition(label)), expected)
        assert_same_units(units(reader.read_partition(label)), expected)  # nothing is kept between calls


def test_a_spawned_process_reads_a_partition_as_the_stream_does(tmp_path: Path) -> None:
    source = write_source(tmp_path / "source", LENGTHS)
    streamed = [unit for unit in units(stations(source).batches()) if unit[0] == "s10"]
    with multiprocessing.get_context("spawn").Pool(1) as pool:
        reads = pool.apply_async(read_in_child, (dataset(source), BATCH_ROWS, "s10")).get(timeout=CHILD_TIMEOUT_S)
    assert len(reads) == 2
    for read in reads:
        assert_same_units(read, streamed)


@pytest.mark.parametrize(
    ("parts", "expected"),
    [
        ((("a", 5), ("b", 3), ("c", 6)), [("a", 4), ("a", 1), ("b", 3), ("c", 4), ("c", 2)]),
        ((("a", 5), ("b", 0), ("c", 6)), [("a", 4), ("a", 1), ("c", 4), ("c", 2)]),
        (((FLAT_PARTITION, 5), (FLAT_PARTITION, 3), (FLAT_PARTITION, 4)), [(FLAT_PARTITION, 4)] * 3),
    ],
)
def test_rebatch_cuts_at_every_label_change(
    parts: tuple[tuple[str, int], ...], expected: list[tuple[str, int]]
) -> None:
    batches = list(rebatch(labelled(*parts), BATCH_ROWS))
    assert [(batch.partition, batch.rows) for batch in batches] == expected
    rows = sum(rows for _, rows in parts)
    assert np.array_equal(np.concatenate([batch["time_s"] for batch in batches]), np.arange(rows))


@pytest.mark.parametrize(
    ("arriving", "message"),
    [
        (("a", "c"), "partition 'c' arrived, which the source did not list"),
        (("a", "b", "a"), "partition 'a' arrived after a partition listed later"),
    ],
)
def test_the_partition_index_refuses_a_stream_it_cannot_record(arriving: tuple[str, ...], message: str) -> None:
    index = PartitionIndex(("a", "b"))
    with pytest.raises(TargetError, match=f"^{message}$"):
        list(index.count(labelled(*((label, 1) for label in arriving))))


def test_dare_tasks_keep_the_partitions(tmp_path: Path) -> None:
    source, reading_dir, preprocessing_dir = build_targets(tmp_path, LENGTHS, drop_missing=True)
    assert index_entries(reading_dir) == [{"label": label, "rows": rows} for label, rows in LENGTHS.items()]
    manifest = read_manifest(reading_dir)
    assert manifest.partitions == list(LABELS)
    assert manifest.widened == ["count"]
    reader = open_intermediate(reading_dir, COLUMNS, BATCH_ROWS)
    assert reader.partitions() == LABELS
    for label in LABELS:
        assert_same_arrays(concatenated(reader.read_partition(label)), source_partition(source, label))

    # The NaN levels, every seventh row, are dropped: time 0 of s1 and time 7 of s2.
    assert index_entries(preprocessing_dir) == [
        {"label": "s1", "rows": 4},
        {"label": "s2", "rows": 2},
        {"label": "s10", "rows": 6},
    ]
    cleaned_manifest = read_manifest(preprocessing_dir)
    assert cleaned_manifest.partitions == list(LABELS)
    assert cleaned_manifest.widened == []
    cleaned = open_intermediate(preprocessing_dir, COLUMNS, BATCH_ROWS)
    for label in LABELS:
        wanted = source_partition(source, label)
        kept = ~np.isnan(wanted["level"])
        batches = list(cleaned.read_partition(label))
        assert {batch.partition for batch in batches} == {label}
        assert_same_arrays(concatenated(batches), {name: array[kept] for name, array in wanted.items()})
    report = json.loads((preprocessing_dir / REPORT_FILE).read_text(encoding="utf-8"))
    assert set(report) == {"rows_in", "rows_out", "drops", "fills", "first_rows"}
    assert (report["rows_in"], report["rows_out"]) == (14, 12)


def test_empty_partitions_first_in_the_middle_and_last(tmp_path: Path) -> None:
    lengths = {"p1": 0, "p2": 5, "p3": 0, "p4": 6, "p5": 0}
    source, reading_dir, preprocessing_dir = build_targets(tmp_path, lengths)
    whole = concatenated(stations(source).batches())
    for target in (reading_dir, preprocessing_dir):
        assert index_entries(target) == [{"label": label, "rows": rows} for label, rows in lengths.items()]
        assert read_manifest(target).partitions == list(lengths)
        reader = open_intermediate(target, COLUMNS, BATCH_ROWS)
        for label in ("p1", "p3", "p5"):
            assert list(reader.read_partition(label)) == []
        assert_same_arrays(concatenated(reader.batches()), whole)


def test_one_partition_writes_no_index(tmp_path: Path) -> None:
    _, reading_dir, preprocessing_dir = build_targets(tmp_path, {"only": 7})
    for target in (reading_dir, preprocessing_dir):
        assert not (target / INDEX_FILE).exists()
        assert read_manifest(target).partitions == ["only"]
        reader = open_intermediate(target, COLUMNS, BATCH_ROWS)
        assert reader.partitions() == ("only",)
        assert {batch.partition for batch in reader.batches()} == {"only"}


def test_dares_tasks_carry_an_empty_listing(tmp_path: Path, register: Register) -> None:
    """A source that lists no partition gives a Reading target of none, and that one a Preprocessing target of none,
    each read back by dare's target reader as no label and no row."""
    register(type("Sparse", (BasinsReader,), {"name": "sparse", "ACCEPTS_EMPTY_LISTING": True}))
    source = write_archive(tmp_path / "source.npz", {}, operator="synthetic")
    for target in build_over(DatasetSection(reader="sparse", source=str(source), columns=COLUMNS), tmp_path):
        manifest = read_manifest(target)
        assert (manifest.partitions, manifest.rows_in, manifest.rows_out) == ([], 0, 0)
        assert not (target / INDEX_FILE).exists()
        reader = open_intermediate(target, COLUMNS, BATCH_ROWS)
        assert reader.partitions() == ()
        assert list(reader.batches()) == []


def test_a_manifest_that_lost_its_partitions_is_refused(tmp_path: Path) -> None:
    """A manifest recording rows but no label, beside no index; one that records its label, and a target without a
    manifest, read as before."""
    _, reading_dir, _ = build_targets(tmp_path, {"only": 7})
    manifest = reading_dir / MANIFEST_FILE
    reader = open_intermediate(reading_dir, COLUMNS, BATCH_ROWS)
    assert reader.partitions() == ("only",)
    rewrite(manifest, lambda data: data.update(partitions=[]))
    with pytest.raises(TargetError) as caught:
        reader.partitions()
    assert str(caught.value) == f"{manifest}: no partition but 7 rows"
    manifest.unlink()
    assert reader.partitions() == (FLAT_PARTITION,)


def test_a_manifest_written_before_partitions_existed(tmp_path: Path) -> None:
    _, reading_dir, _ = build_targets(tmp_path, LENGTHS)

    def older(data: dict[str, Any]) -> None:
        del data["partitions"], data["widened"]
        assert len(data) == 15

    rewrite(reading_dir / MANIFEST_FILE, older)
    manifest = read_manifest(reading_dir)
    assert manifest.partitions == [FLAT_PARTITION]
    assert manifest.widened == []


def first_entry(change: Callable[[dict[str, Any]], object]) -> Callable[[dict[str, Any]], object]:
    return lambda data: change(data["partitions"][0])


@pytest.mark.parametrize(
    "change",
    [
        first_entry(lambda entry: entry.pop("rows")),
        first_entry(lambda entry: entry.update(extra=0)),
        first_entry(lambda entry: entry.update(label=1)),
        first_entry(lambda entry: entry.update(rows=-1)),
        first_entry(lambda entry: entry.update(rows=True)),
        lambda data: data.update(extra=[]),
        lambda data: data.update(partitions={}),
    ],
    ids=["missing-key", "extra-key", "int-label", "negative-rows", "bool-rows", "extra-top-key", "not-a-list"],
)
def test_the_target_reader_refuses_an_index_of_another_shape(
    tmp_path: Path, change: Callable[[dict[str, Any]], object]
) -> None:
    _, reading_dir, _ = build_targets(tmp_path, LENGTHS)
    rewrite(reading_dir / INDEX_FILE, change)
    reader = open_intermediate(reading_dir, COLUMNS, BATCH_ROWS)
    with pytest.raises(TargetError, match=r"index\.json: not a partition index: expected "):
        reader.partitions()


def test_the_target_reader_refuses_a_broken_index(tmp_path: Path) -> None:
    _, reading_dir, _ = build_targets(tmp_path, LENGTHS)
    index, manifest = reading_dir / INDEX_FILE, reading_dir / MANIFEST_FILE
    saved_index, saved_manifest = index.read_bytes(), manifest.read_bytes()

    def refused(message: str) -> None:
        with pytest.raises(TargetError, match=message):
            open_intermediate(reading_dir, COLUMNS, BATCH_ROWS).partitions()
        index.write_bytes(saved_index)
        manifest.write_bytes(saved_manifest)

    index.unlink()
    refused(r"manifest\.json: 3 partitions but no index\.json beside it$")
    index.write_text("not JSON", encoding="utf-8")
    refused(r"index\.json: not a JSON file: ")
    manifest.unlink()
    refused(r"^no manifest at ")
    rewrite(index, lambda data: data["partitions"].reverse())
    refused(r"index\.json: partitions \['s10', 's2', 's1'\] differ from the manifest's \['s1', 's2', 's10'\]$")
    rewrite(index, lambda data: data["partitions"][2].update(rows=5))
    refused(r"index\.json: 13 rows, but the manifest records 14$")
    # the same label twice in both files: the labels agree and the rows add up, but one range would hide the other
    rewrite(index, lambda data: data["partitions"][2].update(label="s1"))
    rewrite(manifest, lambda data: data.update(partitions=["s1", "s2", "s1"]))
    refused(r"index\.json: partition\(s\) \['s1'\] listed more than once$")


def test_the_target_reader_refuses_a_boundary_inside_a_row_group(tmp_path: Path) -> None:
    # Row groups as streamed: s1 4 + 1, s2 3, s10 4 + 2 rows. One row of s2 moved to s10 keeps the labels and the total
    # but ends s2, and starts s10, inside the row group of s2.
    _, reading_dir, _ = build_targets(tmp_path, LENGTHS)

    def moved(data: dict[str, Any]) -> None:
        data["partitions"][1]["rows"] = 2
        data["partitions"][2]["rows"] = 7

    rewrite(reading_dir / INDEX_FILE, moved)
    reader = open_intermediate(reading_dir, COLUMNS, BATCH_ROWS)
    assert reader.partitions() == LABELS
    assert len(list(reader.read_partition("s1"))) == 2
    for label, rows in (("s2", "[5, 7)"), ("s10", "[7, 14)")):
        with pytest.raises(
            ContractError, match=rf"partition '{label}', rows {re.escape(rows)}, splits row group 2$"
        ) as caught:
            list(reader.read_partition(label))
        assert Path(caught.value.location.source).parent == reading_dir / DATA_DIR


def test_the_target_reader_refuses_a_range_beyond_the_stored_rows(tmp_path: Path) -> None:
    _, reading_dir, _ = build_targets(tmp_path, LENGTHS)
    rewrite(reading_dir / INDEX_FILE, lambda data: data["partitions"][2].update(rows=7))
    rewrite(reading_dir / MANIFEST_FILE, lambda data: data.update(rows_out=15))
    reader = open_intermediate(reading_dir, COLUMNS, BATCH_ROWS)
    with pytest.raises(ContractError, match=r"partition 's10', rows \[8, 15\), ends beyond the 14 stored rows$"):
        list(reader.read_partition("s10"))


def test_the_target_reader_refuses_a_partition_gone_from_the_index(tmp_path: Path) -> None:
    # Listed when the read was asked for, renamed in the index and the manifest before it starts.
    _, reading_dir, _ = build_targets(tmp_path, LENGTHS)
    batches = open_intermediate(reading_dir, COLUMNS, BATCH_ROWS).read_partition("s2")

    def renamed(data: dict[str, Any]) -> None:
        data["partitions"][1] = "t2"

    rewrite(reading_dir / INDEX_FILE, lambda data: data["partitions"][1].update(label="t2"))
    rewrite(reading_dir / MANIFEST_FILE, renamed)
    with pytest.raises(TargetError, match=r"index\.json: no partition 's2'$"):
        list(batches)
