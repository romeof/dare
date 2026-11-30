"""The intermediate store: a row group per batch in part files of bounded size, a part even with no batch, bool round
trip, a located schema check of every part."""

from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from helpers import ReadAll, assert_same_arrays

from dare import storage
from dare.contract import Batch
from dare.errors import ContractError, TargetError
from dare.schema import Column, Dtype, Role
from dare.storage import DATA_DIR, PART_ROW_GROUPS, check_schema, open_intermediate, write_intermediate

COLUMNS = (
    Column(name="time_ns", dtype=Dtype.INT64, role=Role.TIME),
    Column(name="flag", dtype=Dtype.BOOL, role=Role.VALUE),
    Column(name="level", dtype=Dtype.FLOAT32, role=Role.VALUE, nullable=True),
)


def batch(start: int, rows: int) -> Batch:
    level = np.arange(start, start + rows, dtype=np.float32)
    level[::3] = np.nan
    return Batch(
        {
            "time_ns": np.arange(start, start + rows, dtype=np.int64),
            "flag": np.arange(start, start + rows) % 2 == 0,
            "level": level,
        }
    )


def parts(directory: Path) -> list[Path]:
    return sorted((directory / DATA_DIR).iterdir())


def test_one_row_group_per_batch_and_a_round_trip(tmp_path: Path, read_all: ReadAll) -> None:
    batches = [batch(0, 5), batch(5, 0), batch(5, 3), batch(8, 4)]
    assert write_intermediate(batches, tmp_path, COLUMNS) == 12
    (part,) = parts(tmp_path)
    assert part.name == "part-000000.parquet"
    stored = pq.ParquetFile(part)
    assert [stored.metadata.row_group(i).num_rows for i in range(stored.num_row_groups)] == [5, 3, 4]
    check_schema(tmp_path, COLUMNS)
    expected = {name: np.concatenate([item[name] for item in batches]) for name in batches[0]}
    assert_same_arrays(read_all(open_intermediate(tmp_path, COLUMNS, 4)), expected)


def test_parts_hold_a_bounded_number_of_row_groups(tmp_path: Path, read_all: ReadAll) -> None:
    """A footer holds every row group's metadata, so a part closes after `PART_ROW_GROUPS` row groups; the parts are
    read back in write order, and a stream ending on a part boundary leaves no empty part."""
    batches = [batch(start, 1) for start in range(2 * PART_ROW_GROUPS + 1)]
    assert write_intermediate(batches, tmp_path, COLUMNS) == len(batches)
    assert [pq.ParquetFile(part).num_row_groups for part in parts(tmp_path)] == [PART_ROW_GROUPS, PART_ROW_GROUPS, 1]
    assert [part.name for part in parts(tmp_path)] == [f"part-00000{index}.parquet" for index in range(3)]
    check_schema(tmp_path, COLUMNS)
    expected = {name: np.concatenate([item[name] for item in batches]) for name in batches[0]}
    assert_same_arrays(read_all(open_intermediate(tmp_path, COLUMNS, 100)), expected)
    boundary = tmp_path / "boundary"
    boundary.mkdir()
    write_intermediate(batches[:PART_ROW_GROUPS], boundary, COLUMNS)
    assert [pq.ParquetFile(part).num_row_groups for part in parts(boundary)] == [PART_ROW_GROUPS]


def test_part_names_must_sort_in_write_order(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(storage, "PART_ROW_GROUPS", 1)
    monkeypatch.setattr(storage, "PART_DIGITS", 1)
    ten, eleven = tmp_path / "ten", tmp_path / "eleven"
    ten.mkdir()
    eleven.mkdir()
    assert write_intermediate([batch(start, 1) for start in range(10)], ten, COLUMNS) == 10
    with pytest.raises(TargetError, match="more than 10 part files; store larger batches"):
        write_intermediate([batch(start, 1) for start in range(11)], eleven, COLUMNS)


def test_no_batch_still_writes_a_part_with_the_schema(tmp_path: Path) -> None:
    assert write_intermediate([], tmp_path, COLUMNS) == 0
    check_schema(tmp_path, COLUMNS)
    (part,) = parts(tmp_path)
    assert pq.ParquetFile(part).metadata.num_rows == 0
    assert list(open_intermediate(tmp_path, COLUMNS, 4).batches()) == []


def test_schema_mismatch_is_located(tmp_path: Path) -> None:
    write_intermediate([batch(0, 3)], tmp_path, COLUMNS)
    other = (*COLUMNS[:2], Column(name="level", dtype=Dtype.FLOAT64, role=Role.VALUE, nullable=True))
    with pytest.raises(ContractError) as caught:
        check_schema(tmp_path, other)
    assert str(caught.value) == (
        f"source={tmp_path / DATA_DIR / 'part-000000.parquet'} batch=0 rows=0-? column=level: stored float "
        "(nullable=True), expected double (nullable=True)"
    )
    renamed = (*COLUMNS[:2], Column(name="ratio", dtype=Dtype.FLOAT32, role=Role.VALUE, nullable=True))
    with pytest.raises(ContractError, match=r"stored columns \['time_ns', 'flag', 'level'\], expected"):
        check_schema(tmp_path, renamed)


def test_every_part_is_checked(tmp_path: Path) -> None:
    write_intermediate([batch(start, 1) for start in range(PART_ROW_GROUPS + 1)], tmp_path, COLUMNS)
    last = parts(tmp_path)[-1]
    level = pa.array([0.5], type=pa.float64())
    pq.write_table(pa.table({"time_ns": [0], "flag": [True], "level": level}), last)
    with pytest.raises(ContractError, match=r"part-000001\.parquet batch=0 rows=0-\? column=level: stored double"):
        check_schema(tmp_path, COLUMNS)


def test_written_fields_are_nullable_so_the_null_check_stays_in_the_reader(tmp_path: Path) -> None:
    write_intermediate([batch(0, 3)], tmp_path, COLUMNS)
    schema = pq.read_schema(parts(tmp_path)[0])
    assert all(field.nullable for field in schema)
    assert schema.field("flag").type == pa.bool_()
