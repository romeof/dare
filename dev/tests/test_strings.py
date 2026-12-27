"""Text and date-times: the contract admits NumPy's variable-width strings and refuses fixed-width text and objects,
re-batching keeps them, dare's own workflow and every built-in reader refuse a string column, a reader's `DTYPES`
declaration is enforced, date-times travel as int64 columns whose unit names the epoch unit, NaT included, and the
conversions a reader and a consumer call refuse what a bare cast would change silently."""

from collections.abc import Generator
from pathlib import Path
from typing import Any

import numpy as np
import pytest
from basins import BasinsReader, write_archive
from helpers import Register
from numpy.typing import NDArray
from test_config import BASE, with_columns
from test_readers import OPTIONS

from dare import (
    FLAT_PARTITION,
    AccessMode,
    Batch,
    Column,
    ConfigError,
    ContractError,
    DatasetSection,
    Dtype,
    Location,
    ReaderError,
    Resource,
    Role,
    StreamSection,
    build_reader,
    datetime_counts,
    datetimes,
    load_workflow,
    run_task,
    strings,
)
from dare.contract import validate_batch
from dare.readers.registry import BUILTIN_MODULES
from dare.streaming import rebatch

TEXT = np.dtypes.StringDType()
NAT = np.iinfo(np.int64).min
NAME = Column(name="name", dtype=Dtype.STRING, role=Role.VALUE)
AREA = Column(name="area", dtype=Dtype.FLOAT64, role=Role.VALUE)
STAMP = Column(name="stamp", dtype=Dtype.INT64, role=Role.TIME, unit="ns")
ROWS = Location("source", 0, 10)  # a unit whose rows a refusal counts from 10
PARQUET = "reader 'parquet' does not read string columns; it reads bool, float32, float64, int32, int64"


def test_the_contract_admits_variable_width_text() -> None:
    raw = {"name": np.array(["north", ""], dtype=TEXT), "area": np.array([1.5, 2.0])}
    batch = validate_batch(raw, (NAME, AREA), Location("source", 0, 0))
    assert batch["name"].dtype == TEXT and batch["name"].tolist() == ["north", ""]


@pytest.mark.parametrize(
    ("text", "dtype"), [(np.array(["north", "s"]), "<U5"), (np.array(["north", "s"], dtype=object), "object")]
)
def test_the_contract_refuses_fixed_width_text_and_objects(text: NDArray[Any], dtype: str) -> None:
    with pytest.raises(ContractError) as caught:
        validate_batch({"name": text, "area": np.array([1.5, 2.0])}, (NAME, AREA), Location("source", 0, 0))
    assert str(caught.value) == f"source=source batch=0 rows=0-1 column=name: dtype {dtype}, expected string"


def test_rebatch_keeps_the_text_dtype() -> None:
    names = [f"basin-{index}" for index in range(5)]

    def batches() -> Generator[Batch, None, None]:
        for start in range(0, len(names), 2):
            yield Batch({"name": np.array(names[start : start + 2], dtype=TEXT)})

    cut = list(rebatch(batches(), 3))
    assert [batch.rows for batch in cut] == [3, 2]
    assert all(batch["name"].dtype == TEXT for batch in cut)
    assert [name for batch in cut for name in batch["name"].tolist()] == names


def test_dares_workflow_refuses_a_string_column(tmp_path: Path) -> None:
    config = with_columns(tmp_path, *BASE["dataset"]["columns"], {"name": "name", "dtype": "string", "role": "value"})
    with pytest.raises(ConfigError) as caught:
        load_workflow(config, [], [])
    index = len(BASE["dataset"]["columns"])
    assert str(caught.value) == (
        f"{config}: dataset.columns.{index}.dtype: dare's own tasks store fixed-width columns only: a string column "
        "needs a project task"
    )


@pytest.mark.parametrize("name", sorted(BUILTIN_MODULES))
def test_every_builtin_reader_refuses_a_string_column(name: str) -> None:
    dataset = DatasetSection(reader=name, source="absent", options=OPTIONS.get(name, {}), columns=(AREA, NAME))
    with pytest.raises(ConfigError) as caught:
        build_reader(dataset, 10)
    assert caught.value.path == "dataset.columns.1.dtype"
    assert caught.value.message == PARQUET.replace("'parquet'", repr(name))  # the literal itself for parquet


def test_a_readers_dtypes_declaration_is_enforced(register: Register) -> None:
    register(type("Floats", (BasinsReader,), {"name": "floats", "DTYPES": frozenset({Dtype.FLOAT64})}))
    count = Column(name="count", dtype=Dtype.INT64, role=Role.VALUE)
    resource = Resource(reader="floats", source="absent.npz", columns=(AREA, count), access=AccessMode.STREAM)
    with pytest.raises(ConfigError) as caught:
        build_reader(resource, 10, "inputs.readings")
    assert str(caught.value) == (
        "inputs.readings.columns.1.dtype: reader 'floats' does not read int64 columns; it reads float64"
    )


class Restored:
    """A consumer turning each date-time column back into `datetime64` of its contract unit."""

    def __init__(self, columns: tuple[Column, ...]) -> None:
        self._units = {column.name: column.unit for column in columns if column.unit is not None}
        self.batches: list[Batch] = []
        self.restored: dict[str, NDArray[Any]] = {}

    def consume(self, directory: Path, batch: Batch) -> None:
        self.batches.append(batch)

    def finish(self, directory: Path) -> int:
        self.restored = {
            name: np.concatenate([batch[name] for batch in self.batches]).astype(f"datetime64[{unit}]")
            for name, unit in self._units.items()
        }
        return sum(batch.rows for batch in self.batches)


def test_date_times_travel_as_int64_nat_included(tmp_path: Path) -> None:
    stamp = np.array(["2026-03-01T00:00:00.000000001", "NaT", "2026-03-02T12:00"], dtype="datetime64[ns]")
    day = np.array(["2026-03-01", "2026-03-03", "NaT"], dtype="datetime64[D]")
    names = np.array(["north", "south", "east"])  # stored as fixed-width text, read as variable-width
    source = write_archive(tmp_path / "dates.npz", {FLAT_PARTITION: {"stamp": stamp, "day": day, "name": names}})
    columns = (
        Column(name="stamp", dtype=Dtype.INT64, role=Role.TIME, unit="ns"),
        Column(name="day", dtype=Dtype.INT64, role=Role.VALUE, unit="D"),
        NAME,
    )
    consumer = Restored(columns)
    run_task(
        task="dates",
        root=tmp_path / "out",
        inputs={"dates": Resource(reader="basins", source=str(source), columns=columns, access=AccessMode.STREAM)},
        stream=StreamSection(batch_rows=2, prefetch_batches=0),
        sections={},
        consumer=consumer,
    )
    assert [batch.rows for batch in consumer.batches] == [2, 1]
    assert consumer.batches[0]["stamp"].tolist() == [stamp[0].astype(np.int64), NAT]
    assert consumer.batches[1]["day"].tolist() == [NAT]
    for name, stored in (("stamp", stamp), ("day", day)):
        assert consumer.restored[name].dtype == stored.dtype
        assert np.array_equal(consumer.restored[name], stored, equal_nan=True)
    assert all(batch["name"].dtype == TEXT for batch in consumer.batches)
    assert [name for batch in consumer.batches for name in batch["name"].tolist()] == names.tolist()


@pytest.mark.parametrize("unit", ["ns", "s", "D"])
def test_date_times_round_trip_through_their_counts(unit: str) -> None:
    column = STAMP.model_copy(update={"unit": unit})
    stamps = np.array(["2026-03-01", "NaT", "1969-12-31"], dtype=f"datetime64[{unit}]")
    counts = datetime_counts(stamps, column, ROWS)
    assert counts.dtype == np.int64 and counts[1] == NAT
    restored = datetimes(counts, column)
    assert restored.dtype == stamps.dtype
    assert np.array_equal(restored, stamps, equal_nan=True)


@pytest.mark.parametrize(
    ("values", "dtype"),
    [(np.array(["2026-03-01", "NaT"], dtype="datetime64[ms]"), "datetime64[ms]"), (np.array([1, 2]), "int64")],
    ids=["another-unit", "counts"],
)
def test_date_times_of_another_dtype_are_refused_not_rescaled(values: NDArray[Any], dtype: str) -> None:
    with pytest.raises(ReaderError) as caught:
        datetime_counts(values, STAMP, ROWS)
    assert str(caught.value) == f"source=source batch=0 rows=10-11 column=stamp: dtype {dtype}, expected datetime64[ns]"


def test_a_masked_date_time_is_refused_at_its_row() -> None:
    """Re-batching drops a mask: the value under it would arrive as a real date."""
    stamps = np.ma.masked_array(np.array(["2026-03-01", "1900-01-01"], dtype="datetime64[ns]"), mask=[False, True])
    with pytest.raises(ReaderError) as caught:
        datetime_counts(stamps, STAMP, ROWS)
    message = "masked value at row 11: a missing date-time is NaT"
    assert str(caught.value) == f"source=source batch=0 rows=10-11 column=stamp: {message}"
    assert datetime_counts(stamps[:1], STAMP, ROWS).tolist() == [stamps[0].astype(np.int64)]  # nothing masked


@pytest.mark.parametrize(
    "unit", ["Y", "M", "W", "D", "h", "m", "s", "ms", "us", "\u03bcs", "ns", "ps", "fs", "as", "10ms", "999999999s"]
)
def test_every_epoch_unit_converts_both_ways(unit: str) -> None:
    column = STAMP.model_copy(update={"unit": unit})
    counts = np.array([-1, 0, 1, NAT])
    stamps = datetimes(counts, column)
    assert stamps.dtype == np.dtype(f"datetime64[{unit}]") and np.isnat(stamps).tolist() == [False, False, False, True]
    assert np.array_equal(datetime_counts(stamps, column, ROWS), counts)


# NumPy refuses the first four, takes a divisor, `generic` and two fields, and ends the interpreter on a zero multiple
# or divisor.
@pytest.mark.parametrize(
    "unit", ["kg", "", "2147483648s", "s/7", "s/2", "generic", "ns],i4,datetime64[s", "0s", "m/0", None]
)
def test_a_column_without_an_epoch_unit_converts_neither_way(unit: str | None) -> None:
    column = STAMP.model_copy(update={"unit": unit})
    with pytest.raises(ValueError) as read:
        datetime_counts(np.array(["NaT"], dtype="datetime64[ns]"), column, ROWS)
    with pytest.raises(ValueError) as consumed:
        datetimes(np.array([NAT]), column)
    wrong = "no unit: a date-time column names its epoch unit"
    if unit is not None:
        wrong = f"unit {unit!r}, not the epoch unit a date-time column names"
    assert str(read.value) == str(consumed.value) == f"column 'stamp' has {wrong}"


def test_float_counts_are_refused_not_truncated() -> None:
    with pytest.raises(ValueError) as caught:
        datetimes(np.array([1.5]), STAMP)
    assert str(caught.value) == "column 'stamp' holds float64, expected the int64 counts of a date-time"


def test_text_already_of_the_contracts_dtype_is_returned_as_is() -> None:
    text = np.array(["north", ""], dtype=TEXT)
    assert strings(text, NAME, ROWS) is text


@pytest.mark.parametrize(
    "dtype",
    ["U", "O", np.dtypes.StringDType(coerce=False), np.dtypes.StringDType(na_object=None)],
    ids=["fixed-width", "object", "strict", "nullable"],
)
def test_a_readers_text_is_cast_to_the_contracts_dtype(dtype: Any) -> None:
    converted = strings(np.array(["north", ""], dtype=dtype), NAME, ROWS)
    assert converted.dtype == TEXT and converted.tolist() == ["north", ""]


MISSING = "missing value at row 11: the contract has no nullable text"


@pytest.mark.parametrize(
    ("values", "message"),
    [
        (np.array(["north", None], dtype=object), MISSING),
        (np.array(["north", np.nan], dtype=object), MISSING),
        (np.array(["north", None], dtype=np.dtypes.StringDType(na_object=None)), MISSING),
        (np.array(["north", "N/A"], dtype=np.dtypes.StringDType(na_object="N/A")), MISSING),
        (np.ma.masked_array(["north", "gone"], mask=[False, True]), MISSING),
        (np.ma.masked_array(np.array(["north", "gone"], dtype=TEXT), mask=[False, True]), MISSING),
        (np.ma.masked_array(["north", "\ud800"], mask=[False, True]), MISSING),  # whatever the mask hides
        (np.array(["north", 5], dtype=object), "row 11 holds a int, not text"),
        (np.array([1, 2]), "dtype int64, expected text"),
    ],
    ids=[
        "none",
        "nan",
        "nullable",
        "text-sentinel",
        "masked",
        "masked-contract-dtype",
        "masked-surrogate",
        "object-int",
        "int64",
    ],
)
def test_a_missing_value_and_what_is_not_text_are_refused(values: NDArray[Any], message: str) -> None:
    with pytest.raises(ReaderError) as caught:
        strings(values, NAME, ROWS)
    assert str(caught.value) == f"source=source batch=0 rows=10-11 column=name: {message}"


@pytest.mark.parametrize(
    ("values", "refused"),
    [
        (np.array(["north", "\ud800"], dtype=object), UnicodeEncodeError),
        (np.array(["north", "\ud800"]), TypeError),
        (np.array(["north", "\ud800"]).astype(">U5"), TypeError),
        (np.array([0x6E, 0x110000], dtype=np.uint32).view("U1"), TypeError),
    ],
    ids=["object", "fixed-width", "big-endian", "past-unicode"],
)
def test_text_numpy_cannot_store_is_refused_at_its_row(values: NDArray[Any], refused: type[Exception]) -> None:
    """A lone surrogate, and a code point past Unicode, which damaged fixed-width text may hold."""
    with pytest.raises(ReaderError) as caught:
        strings(values, NAME, ROWS)
    assert type(caught.value.__cause__) is refused
    reason = f"{refused.__name__}: {caught.value.__cause__}"
    located = "source=source batch=0 rows=10-11 column=name: row 11 holds text NumPy cannot store"
    assert str(caught.value) == f"{located}: {reason}"
