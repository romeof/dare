"""The intermediate store: a row group per batch in part files of bounded size, each column in its encoding without a
dictionary, a part even with no batch, bool round trip, a located schema check of every part, a damaged part named by
its error, and a damaged stored value detected by its page checksum."""

from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from helpers import ReadAll, assert_same_arrays

from dare import storage
from dare.contract import Batch
from dare.errors import ContractError, ReaderError, TargetError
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
    group = stored.metadata.row_group(0)
    assert {group.column(i).path_in_schema: set(group.column(i).encodings) for i in range(group.num_columns)} == {
        "time_ns": {"RLE", "DELTA_BINARY_PACKED"},
        "flag": {"RLE", "PLAIN"},
        "level": {"RLE", "BYTE_STREAM_SPLIT"},
    }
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


def middle_of_three_parts(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """`part-000001.parquet` of an intermediate of three one-row parts."""
    monkeypatch.setattr(storage, "PART_ROW_GROUPS", 1)
    write_intermediate([batch(start, 1) for start in range(3)], tmp_path, COLUMNS)
    return parts(tmp_path)[1]


def complement(path: Path, offset: int) -> None:
    """The four bytes at `offset` each replaced by its complement, as the audit's corruption probe did."""
    with path.open("r+b") as handle:
        handle.seek(offset)
        original = handle.read(4)
        handle.seek(offset)
        handle.write(bytes(255 - byte for byte in original))


def level_chunk(part: Path) -> tuple[int, int]:
    """The `level` column chunk of the part's first row group: its first byte (its dictionary page's, when it has one)
    and its size."""
    with pq.ParquetFile(part) as file:
        chunk = file.metadata.row_group(0).column(2)
    start = chunk.dictionary_page_offset if chunk.has_dictionary_page else chunk.data_page_offset
    return start, chunk.total_compressed_size


def test_a_damaged_data_page_names_its_part(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The last four bytes of the `level` column chunk of the part's first row group: inside its data page."""
    part = middle_of_three_parts(tmp_path, monkeypatch)
    start, size = level_chunk(part)
    complement(part, start + size - 4)
    reader = open_intermediate(tmp_path, COLUMNS, 4)
    with pytest.raises(ReaderError) as caught:
        list(reader.batches())
    assert caught.value.location.source == str(part)
    assert isinstance(caught.value.__cause__, reader.LIBRARY_ERRORS)


def test_a_damaged_stored_value_is_detected(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The part's one `level` value (NaN, little-endian float32 bytes `00 00 c0 7f`) damaged where its column chunk
    stores it: a dictionary page would decode it silently wrong, a page checksum detects it. Without verification the
    part reads cleanly, the value decoded to the complemented bytes: the checksum alone catches the damage."""
    part = middle_of_three_parts(tmp_path, monkeypatch)
    start, size = level_chunk(part)
    value = bytes.fromhex("0000c07f")
    stored = part.read_bytes()[start : start + size]
    assert stored.count(value) == 1
    complement(part, start + stored.index(value))
    reader = open_intermediate(tmp_path, COLUMNS, 4)
    with pytest.raises(ReaderError) as caught:
        list(reader.batches())
    assert caught.value.location.source == str(part)
    assert isinstance(caught.value.__cause__, reader.LIBRARY_ERRORS)
    with pq.ParquetFile(part, page_checksum_verification=False) as file:
        level = file.read(columns=["level"]).column("level").to_numpy()
    assert not np.isnan(level).any()
    assert level.tobytes() == bytes(255 - byte for byte in value)


def test_a_damaged_footer_names_its_part(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The footer length before the trailing `PAR1`, complemented to a length beyond the file."""
    part = middle_of_three_parts(tmp_path, monkeypatch)
    complement(part, part.stat().st_size - 8)
    with pytest.raises(ReaderError) as caught:
        check_schema(tmp_path, COLUMNS)
    assert caught.value.location.source == str(part)
    assert isinstance(caught.value.__cause__, pa.ArrowInvalid)


def test_written_fields_are_nullable_so_the_null_check_stays_in_the_reader(tmp_path: Path) -> None:
    write_intermediate([batch(0, 3)], tmp_path, COLUMNS)
    schema = pq.read_schema(parts(tmp_path)[0])
    assert all(field.nullable for field in schema)
    assert schema.field("flag").type == pa.bool_()
