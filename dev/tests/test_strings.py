"""Text and date-times: the contract admits NumPy's variable-width strings and refuses fixed-width text and objects,
re-batching keeps them, dare's own workflow and every built-in reader refuse a string column, a reader's `DTYPES`
declaration is enforced, and date-times travel as int64 columns whose unit names the epoch unit, NaT included."""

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
    Resource,
    Role,
    StreamSection,
    build_reader,
    load_workflow,
    run_task,
)
from dare.contract import validate_batch
from dare.readers.registry import BUILTIN_MODULES
from dare.streaming import rebatch

TEXT = np.dtypes.StringDType()
NAT = np.iinfo(np.int64).min
NAME = Column(name="name", dtype=Dtype.STRING, role=Role.VALUE)
AREA = Column(name="area", dtype=Dtype.FLOAT64, role=Role.VALUE)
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
