"""The data contract at the reader boundary: one test per violation, each with its located message (criterion 13)."""

import re
from typing import Any

import numpy as np
import pytest
from numpy.typing import NDArray

from dare.contract import Batch, validate_batch
from dare.errors import ContractError, Location
from dare.schema import Column, Dtype, Role

COLUMNS = (
    Column(name="time_ns", dtype=Dtype.INT64, role=Role.TIME),
    Column(name="sensor_id", dtype=Dtype.INT32, role=Role.KEY),
    Column(name="pressure", dtype=Dtype.FLOAT32, role=Role.VALUE),
    Column(name="humidity", dtype=Dtype.FLOAT32, role=Role.VALUE, nullable=True),
)
LOCATION = Location("data/in.bin", 2, 10)


def raw(**replaced: Any) -> dict[str, NDArray[Any]]:
    arrays: dict[str, NDArray[Any]] = {
        "time_ns": np.arange(3, dtype=np.int64),
        "sensor_id": np.zeros(3, dtype=np.int32),
        "pressure": np.array([1000.0, 1001.0, 1002.0], dtype=np.float32),
        "humidity": np.array([40.0, np.nan, 41.0], dtype=np.float32),
    }
    arrays.update(replaced)
    return arrays


def check(arrays: dict[str, NDArray[Any]], message: str) -> None:
    with pytest.raises(ContractError, match=f"^{re.escape(message)}$"):
        validate_batch(arrays, COLUMNS, LOCATION)


def test_valid_batch_is_read_only_and_keeps_nan_in_a_nullable_column() -> None:
    batch = validate_batch(raw(), COLUMNS, LOCATION)
    assert isinstance(batch, Batch)
    assert batch.rows == 3
    assert list(batch) == [column.name for column in COLUMNS]
    assert np.isnan(batch["humidity"][1])
    with pytest.raises(ValueError, match="read-only"):
        batch["pressure"][0] = 0.0


def test_missing_column() -> None:
    arrays = raw()
    del arrays["humidity"]
    check(arrays, "source=data/in.bin batch=2 rows=10-? column=humidity: missing column(s) ['humidity']")


def test_extra_column() -> None:
    check(
        raw(extra=np.zeros(3)),
        "source=data/in.bin batch=2 rows=10-? column=extra: unexpected column(s) ['extra']",
    )


def test_reordered_columns() -> None:
    arrays = raw()
    reordered = {name: arrays[name] for name in ("sensor_id", "time_ns", "pressure", "humidity")}
    check(
        reordered,
        "source=data/in.bin batch=2 rows=10-?: columns out of order: "
        "['sensor_id', 'time_ns', 'pressure', 'humidity'], expected ['time_ns', 'sensor_id', 'pressure', 'humidity']",
    )


def test_wrong_dtype() -> None:
    check(
        raw(pressure=np.zeros(3, dtype=np.float64)),
        "source=data/in.bin batch=2 rows=10-12 column=pressure: dtype float64, expected float32",
    )


def test_two_dimensional_column() -> None:
    check(
        raw(pressure=np.zeros((3, 2), dtype=np.float32)),
        "source=data/in.bin batch=2 rows=10-? column=pressure: expected a 1-D array, got shape (3, 2)",
    )


def test_not_an_array() -> None:
    check(
        raw(pressure=[1.0, 2.0, 3.0]),
        "source=data/in.bin batch=2 rows=10-? column=pressure: expected a NumPy array, got list",
    )


def test_unequal_lengths() -> None:
    check(
        raw(humidity=np.zeros(4, dtype=np.float32)),
        "source=data/in.bin batch=2 rows=10-? column=humidity: length 4 differs from column 'time_ns''s 3",
    )


def test_nan_in_a_non_nullable_column() -> None:
    check(
        raw(pressure=np.array([1000.0, 1001.0, np.nan], dtype=np.float32)),
        "source=data/in.bin batch=2 rows=10-12 column=pressure: NaN at row 12 in a non-nullable column",
    )


def test_select_slices_views_and_masks_copies() -> None:
    batch = validate_batch(raw(), COLUMNS, LOCATION)
    head = batch.select(slice(0, 2))
    assert head.rows == 2
    assert np.shares_memory(head["pressure"], batch["pressure"])
    picked = batch.select(np.array([True, False, True]))
    assert picked["time_ns"].tolist() == [0, 2]
    assert not np.shares_memory(picked["pressure"], batch["pressure"])
