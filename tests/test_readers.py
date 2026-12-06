"""Every reader (criterion 3): the shipped examples, round trips through the generator's writers, read modes, zero
rows and column order; DARE-detected failures raise with no cause, library-detected ones are wrapped with theirs."""

import importlib
import shutil
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Any

import generate
import h5py
import numpy as np
import numpy.lib.format
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import uproot
from helpers import FORMATS, LoadExample, ReadAll, assert_same_arrays
from numpy.typing import NDArray

from dare.errors import ContractError, Location, ReaderError
from dare.readers import REGISTRY, Reader, base, build_reader
from dare.readers.hdf5 import Hdf5Reader
from dare.schema import Column, DatasetSection, Dtype, Role

OPTIONS: dict[str, dict[str, Any]] = {"hdf5": {"group": generate.GROUP}, "root": {"tree": generate.TREE}}
COLUMNS = (
    Column(name="time_ns", dtype=Dtype.INT64, role=Role.TIME),
    Column(name="sensor_id", dtype=Dtype.INT32, role=Role.KEY),
    Column(name="flag", dtype=Dtype.BOOL, role=Role.VALUE),
    Column(name="level", dtype=Dtype.FLOAT64, role=Role.VALUE, nullable=True),
    Column(name="ratio", dtype=Dtype.FLOAT32, role=Role.VALUE),
)
ROWS = 50
BIT_PATTERNS = 20_000  # per float dtype: the audit's probe found no mismatch among 10**6 float32 and 10**5 float64


def mixed() -> dict[str, NDArray[Any]]:
    """A bool, int and float dataset in contract order, with a NaN in the nullable column."""
    rng = np.random.default_rng(7)
    level = rng.normal(size=ROWS)
    level[3] = np.nan
    return {
        "time_ns": np.arange(ROWS, dtype=np.int64) * 10**9,
        "sensor_id": (np.arange(ROWS) % 3).astype(np.int32),
        "flag": np.arange(ROWS) % 2 == 0,
        "level": level,
        "ratio": rng.uniform(size=ROWS).astype(np.float32),
    }


def write(fmt: str, directory: Path, arrays: dict[str, NDArray[Any]]) -> Path:
    """`arrays` written by the generator's writer for `fmt`; zero-length arrays write a zero-row source."""
    path = directory / generate.FILES[fmt]
    rows = len(next(iter(arrays.values())))
    dtypes = {name: array.dtype for name, array in arrays.items()}
    generate.WRITERS[fmt](path, dtypes, rows, [arrays] if rows else [])
    return path


def reader(fmt: str, source: Path, batch_rows: int = 65536, **options: Any) -> Reader:
    dataset = DatasetSection(
        reader=fmt, source=str(source), options={**OPTIONS.get(fmt, {}), **options}, columns=COLUMNS
    )
    return build_reader(dataset, batch_rows)


def read_error(fmt: str, source: Path, **options: Any) -> ReaderError:
    with pytest.raises(ReaderError) as caught:
        list(reader(fmt, source, **options).batches())
    return caught.value


@pytest.mark.parametrize("fmt", FORMATS)
def test_example_loads_through_its_shipped_overlay(fmt: str, load_example: LoadExample, read_all: ReadAll) -> None:
    workflow = load_example(fmt)
    assert_same_arrays(read_all(build_reader(workflow.dataset, workflow.reading.batch_rows)), generate.dataset())


def test_every_builtin_registers_from_its_module() -> None:
    """Each built-in's registry line names the module whose import registers it under that name."""
    from dare.readers.registry import BUILTIN_MODULES

    for name, module in BUILTIN_MODULES.items():
        importlib.import_module(module)
        assert REGISTRY[name].__module__ == module
        assert REGISTRY[name].name == name


@pytest.mark.parametrize("fmt", FORMATS)
def test_bool_int_float_dataset_round_trips(fmt: str, tmp_path: Path, read_all: ReadAll) -> None:
    assert_same_arrays(read_all(reader(fmt, write(fmt, tmp_path, mixed()))), mixed())


def test_a_parquet_file_without_page_checksums_is_read(tmp_path: Path, read_all: ReadAll) -> None:
    """A file written by pyarrow with its defaults (dictionary encoding) and no page checksum reads with the reader's
    verification on: it checks only the pages that carry one."""
    path = tmp_path / "foreign.parquet"
    pq.write_table(pa.table(mixed()), path, write_page_checksum=False)
    assert_same_arrays(read_all(reader("parquet", path)), mixed())


@pytest.mark.parametrize("fmt", ["csv", "jsonl"])
def test_text_formats_round_trip_float_bit_patterns(fmt: str, tmp_path: Path, read_all: ReadAll) -> None:
    """Random finite float32 and float64 bit patterns, subnormals among them, written as the generator writes them
    (shortest text) and read back bit for bit."""
    rng = np.random.default_rng(6)
    ratio = rng.integers(0, 2**32, 2 * BIT_PATTERNS, dtype=np.uint32).view(np.float32)
    level = rng.integers(0, 2**64, 2 * BIT_PATTERNS, dtype=np.uint64).view(np.float64)
    ratio, level = ratio[np.isfinite(ratio)][:BIT_PATTERNS], level[np.isfinite(level)][:BIT_PATTERNS]
    assert np.any(np.abs(ratio) < np.finfo(np.float32).tiny)
    assert np.any(np.abs(level) < np.finfo(np.float64).tiny)
    arrays = {
        "time_ns": np.arange(BIT_PATTERNS, dtype=np.int64),
        "sensor_id": np.zeros(BIT_PATTERNS, dtype=np.int32),
        "flag": np.zeros(BIT_PATTERNS, dtype=np.bool_),
        "level": level,
        "ratio": ratio,
    }
    found = read_all(reader(fmt, write(fmt, tmp_path, arrays)))
    assert np.array_equal(found["ratio"].view(np.uint32), ratio.view(np.uint32))
    assert np.array_equal(found["level"].view(np.uint64), level.view(np.uint64))


@pytest.mark.parametrize("fmt", ["csv", "jsonl"])
def test_small_blocks_are_coalesced_into_units_of_batch_rows(
    fmt: str, load_example: LoadExample, read_all: ReadAll
) -> None:
    workflow = load_example(fmt, "dataset.options.block_size=4096", "reading.batch_rows=300")
    example = build_reader(workflow.dataset, workflow.reading.batch_rows)
    sizes = [batch.rows for batch in example.batches()]
    assert len(sizes) > 1
    assert all(size >= 300 for size in sizes[:-1])
    assert_same_arrays(read_all(example), generate.dataset())


@pytest.mark.parametrize("fmt", ["arrow", "npy"])
def test_memory_mapped_reads(fmt: str, load_example: LoadExample, read_all: ReadAll) -> None:
    workflow = load_example(fmt, "dataset.options.memory_map=true")
    assert_same_arrays(read_all(build_reader(workflow.dataset, workflow.reading.batch_rows)), generate.dataset())


@pytest.mark.parametrize("memory_map", [False, True])
def test_npy_longer_than_its_header_yields_the_declared_rows(
    memory_map: bool, tmp_path: Path, read_all: ReadAll
) -> None:
    directory = write("npy", tmp_path, mixed())
    for file in directory.iterdir():
        with file.open("ab") as handle:
            handle.write(bytes(64))
    assert_same_arrays(read_all(reader("npy", directory, memory_map=memory_map)), mixed())


@pytest.mark.parametrize(
    ("fmt", "options"),
    [(fmt, {}) for fmt in FORMATS] + [("npy", {"memory_map": True}), ("arrow", {"memory_map": True})],
)
def test_zero_rows_yield_no_batch(fmt: str, options: dict[str, Any], tmp_path: Path) -> None:
    empty = {name: array[:0] for name, array in mixed().items()}
    assert list(reader(fmt, write(fmt, tmp_path, empty), **options).batches()) == []


@pytest.mark.parametrize("content", [b"\n", b"  \n\n"])
def test_blank_json_lines_file_yields_no_batch(content: bytes, tmp_path: Path) -> None:
    source = tmp_path / "sensors.jsonl"
    source.write_bytes(content)
    assert list(reader("jsonl", source).batches()) == []


def test_zero_byte_csv_is_a_wrapped_library_error(tmp_path: Path) -> None:
    """A CSV without even a header names no column: unlike a header-only CSV, it is no zero-row input."""
    source = tmp_path / "sensors.csv"
    source.write_bytes(b"")
    assert isinstance(read_error("csv", source).__cause__, pa.ArrowInvalid)


@pytest.mark.parametrize("fmt", ["hdf5", "root", "parquet", "arrow", "csv", "jsonl"])
def test_other_column_order_and_an_extra_column(fmt: str, tmp_path: Path, read_all: ReadAll) -> None:
    arrays = mixed()
    stored = {"extra": np.arange(ROWS, dtype=np.int64), **{name: arrays[name] for name in reversed(list(arrays))}}
    assert_same_arrays(read_all(reader(fmt, write(fmt, tmp_path, stored))), arrays)


def test_npy_resolves_only_the_contract_columns_files(tmp_path: Path) -> None:
    """Keys, manifest inputs and `describe` list exactly the files read: another `.npy` file in the directory is not."""
    directory = write("npy", tmp_path, {"extra": np.arange(ROWS, dtype=np.int64), **mixed()})
    assert (directory / "extra.npy").is_file()
    assert reader("npy", directory).resolve() == tuple(sorted(directory / f"{name}.npy" for name in mixed()))


def write_parquet_parts(directory: Path, parts: dict[str, dict[str, NDArray[Any]]]) -> Path:
    """Each mapping written as one Parquet file named by its key, in reverse name order, so that only the reader's
    sort can restore the order; a file of another suffix and a subdirectory sit beside them."""
    directory.mkdir()
    for name, arrays in reversed(parts.items()):
        dtypes = {column: array.dtype for column, array in arrays.items()}
        generate.write_parquet(directory / name, dtypes, len(arrays["time_ns"]), [arrays])
    (directory / "_SUCCESS").write_bytes(b"")
    (directory / "nested.parquet").mkdir()
    return directory


def test_parquet_directory_reads_its_part_files_in_name_order(tmp_path: Path, read_all: ReadAll) -> None:
    arrays = mixed()
    names = ("part-0.parquet", "part-1.parquet", "part-2.parquet")
    cuts = ((0, 17), (17, 34), (34, ROWS))
    split = {
        name: {column: array[a:b] for column, array in arrays.items()} for name, (a, b) in zip(names, cuts, strict=True)
    }
    source = write_parquet_parts(tmp_path / "parts", split)
    parquet = reader("parquet", source)
    assert parquet.resolve() == tuple(source / name for name in names)
    assert [batch.rows for batch in parquet.batches()] == [17, 17, 16]
    assert_same_arrays(read_all(parquet), arrays)


def test_parquet_part_missing_a_column_is_located(tmp_path: Path) -> None:
    arrays = mixed()
    second = {column: array[25:] for column, array in arrays.items() if column != "ratio"}
    split = {"part-0.parquet": {column: array[:25] for column, array in arrays.items()}, "part-1.parquet": second}
    source = write_parquet_parts(tmp_path / "parts", split)
    error = read_error("parquet", source)
    part = source / "part-1.parquet"
    assert str(error) == f"source={part} batch=1 rows=25-? column=ratio: the source has no such column"
    assert error.__cause__ is None


def test_parquet_directory_without_part_files(tmp_path: Path) -> None:
    source = write_parquet_parts(tmp_path / "parts", {})
    assert str(read_error("parquet", source)) == f"source={source} batch=0 rows=0-?: source not found: no file to read"


def test_resolve_after_a_stream_reports_at_the_configured_source(tmp_path: Path) -> None:
    """A stream over a part directory leaves the location at its last part and batch; a later `resolve`, as Reading's
    after its stream, still reports at the configured source, batch 0, row 0."""
    arrays = mixed()
    cuts = {"part-0.parquet": (0, 25), "part-1.parquet": (25, ROWS)}
    split = {name: {column: array[a:b] for column, array in arrays.items()} for name, (a, b) in cuts.items()}
    source = write_parquet_parts(tmp_path / "parts", split)
    parquet = reader("parquet", source)
    assert [batch.rows for batch in parquet.batches()] == [25, 25]
    assert parquet.location == Location(str(source / "part-1.parquet"), 2, ROWS)
    for name in split:
        (source / name).unlink()
    with pytest.raises(ReaderError) as caught:
        parquet.resolve()
    assert str(caught.value) == f"source={source} batch=0 rows=0-?: source not found: no file to read"


def test_unpadded_parquet_parts_are_read_in_natural_order(tmp_path: Path, read_all: ReadAll) -> None:
    """Eleven parts `part-1` … `part-11`, each the next time slice: `part-2` is read before `part-10`."""
    arrays = mixed()
    cuts = [ROWS * index // 11 for index in range(12)]
    split = {
        f"part-{index + 1}.parquet": {column: array[cuts[index] : cuts[index + 1]] for column, array in arrays.items()}
        for index in range(11)
    }
    source = write_parquet_parts(tmp_path / "parts", split)
    parquet = reader("parquet", source)
    assert parquet.resolve() == tuple(source / f"part-{number}.parquet" for number in range(1, 12))
    assert_same_arrays(read_all(parquet), arrays)


def test_parquet_part_names_match_and_sort_case_sensitively(tmp_path: Path) -> None:
    """`part-c.PARQUET` is read on no platform, and `part-B` sorts before `part-a` (66 < 97) on every platform."""
    empty = {column: array[:0] for column, array in mixed().items()}
    names = ("part-a.parquet", "part-B.parquet", "part-c.PARQUET")
    source = write_parquet_parts(tmp_path / "parts", dict.fromkeys(names, empty))
    assert reader("parquet", source).resolve() == (source / "part-B.parquet", source / "part-a.parquet")


def test_natural_key_is_one_order_on_every_platform() -> None:
    stems = ("part-10", "part-2", "part-1", "part-11", "part-01", "part-a", "part-B", "part-000001", "part-000000")
    names = [f"{stem}.parquet" for stem in stems]
    expected = ["part-000000", "part-000001", "part-01", "part-1", "part-2", "part-10", "part-11", "part-B", "part-a"]
    for name in names:
        assert base.natural_key(PurePosixPath(name)) == base.natural_key(PureWindowsPath(name))
    for flavour in (PurePosixPath, PureWindowsPath):
        assert [path.stem for path in sorted(map(flavour, names), key=base.natural_key)] == expected


def test_npy_file_suffix_matches_case_sensitively(load_example: LoadExample, tmp_path: Path) -> None:
    """A copy of the NPY example whose humidity file is named `humidity.NPY`: that file is not read, on any platform."""
    workflow = load_example("npy")
    source = tmp_path / "sensors_npy"
    shutil.copytree(workflow.dataset.source, source)
    (source / "humidity.npy").rename(source / "humidity.NPY")
    dataset = workflow.dataset.model_copy(update={"source": str(source)})
    with pytest.raises(ReaderError) as caught:
        list(build_reader(dataset, workflow.reading.batch_rows).batches())
    assert str(caught.value) == f"source={source} batch=0 rows=0-? column=humidity: the source has no such column"


@pytest.mark.parametrize("fmt", FORMATS)
def test_missing_source(fmt: str, tmp_path: Path) -> None:
    source = tmp_path / "absent"
    error = read_error(fmt, source)
    assert str(error) == f"source={source} batch=0 rows=0-?: source not found: no file to read"
    assert error.__cause__ is None
    with pytest.raises(ReaderError):
        reader(fmt, source).resolve()


@pytest.mark.parametrize("fmt", FORMATS)
def test_missing_column(fmt: str, tmp_path: Path) -> None:
    arrays = mixed()
    del arrays["ratio"]
    source = write(fmt, tmp_path, arrays)
    error = read_error(fmt, source)
    assert error.__cause__ is None
    if fmt == "jsonl":  # no header: an absent key reads as a null
        assert (
            str(error) == f"source={source} batch=0 rows=0-49 column=ratio: 50 null value(s) in a non-nullable column"
        )
    else:
        assert str(error) == f"source={source} batch=0 rows=0-? column=ratio: the source has no such column"


def test_two_dimensional_hdf5_dataset(tmp_path: Path) -> None:
    source = tmp_path / "flat.h5"
    with h5py.File(source, "w") as file:
        group = file.create_group(generate.GROUP)
        for name, array in mixed().items():
            group.create_dataset(name, data=np.stack([array, array], axis=1) if name == "level" else array)
    error = read_error("hdf5", source)
    assert "column=level: expected a 1-D array, got shape (50, 2)" in str(error)
    assert error.__cause__ is None


@pytest.mark.parametrize("memory_map", [False, True])
def test_two_dimensional_npy(memory_map: bool, tmp_path: Path) -> None:
    directory = write("npy", tmp_path, mixed())
    np.save(directory / "level.npy", np.zeros((ROWS, 2)))
    error = read_error("npy", directory, memory_map=memory_map)
    assert "column=level: expected a 1-D array, got shape (50, 2)" in str(error)
    assert error.__cause__ is None


@pytest.mark.parametrize("fmt", ["hdf5", "npy"])
def test_unequal_lengths(fmt: str, tmp_path: Path) -> None:
    arrays = mixed()
    source = write(fmt, tmp_path, arrays)
    if fmt == "npy":
        np.save(source / "ratio.npy", arrays["ratio"][:-1])
    else:
        with h5py.File(source, "r+") as file:
            del file[generate.GROUP]["ratio"]
            file[generate.GROUP].create_dataset("ratio", data=arrays["ratio"][:-1])
    error = read_error(fmt, source)
    assert "column=ratio: length 49 differs from column 'time_ns''s 50" in str(error)
    assert error.__cause__ is None


@pytest.mark.parametrize("memory_map", [False, True])
def test_npy_cut_inside_its_data(memory_map: bool, tmp_path: Path) -> None:
    directory = write("npy", tmp_path, mixed())
    file = directory / "ratio.npy"
    size = file.stat().st_size
    with file.open("r+b") as handle:
        handle.truncate(size - 8)
    error = read_error("npy", directory, memory_map=memory_map)
    assert f"column=ratio: file holds {size - 8} bytes; its header declares {size}" in str(error)
    assert error.__cause__ is None


def test_npy_truncated_between_two_batches(tmp_path: Path) -> None:
    directory = write("npy", tmp_path, mixed())
    batches = reader("npy", directory, batch_rows=20).batches()
    assert next(batches).rows == 20
    file = directory / "ratio.npy"
    with file.open("r+b") as handle:
        handle.truncate(file.stat().st_size - 20 * 4)
    with pytest.raises(ReaderError) as caught:
        next(batches)
    assert "batch=1 rows=20-? column=ratio: file ended after 30 of its 50 rows" in str(caught.value)
    assert caught.value.__cause__ is None
    batches.close()


@pytest.mark.parametrize("fmt", ["hdf5", "root", "parquet", "arrow", "npy"])
def test_stored_dtype_other_than_the_contract(fmt: str, tmp_path: Path) -> None:
    arrays = mixed()
    arrays["ratio"] = arrays["ratio"].astype(np.float64)
    source = write(fmt, tmp_path, arrays)
    expected = ReaderError if fmt in ("parquet", "arrow") else ContractError
    with pytest.raises(expected) as caught:
        list(reader(fmt, source).batches())
    message = "stored type double, expected float" if expected is ReaderError else "dtype float64, expected float32"
    assert f"column=ratio: {message}" in str(caught.value)
    assert caught.value.__cause__ is None


@pytest.mark.parametrize("fmt", ["hdf5", "npy"])
def test_big_endian_column_is_refused(fmt: str, load_example: LoadExample, tmp_path: Path) -> None:
    """Byte order is part of the dtype: a big-endian copy of a float32 column is a located error, never a silent
    conversion."""
    workflow = load_example(fmt)
    example = Path(workflow.dataset.source)
    source = tmp_path / example.name
    if fmt == "npy":
        shutil.copytree(example, source)
        np.save(source / "temperature.npy", np.load(source / "temperature.npy").astype(">f4"))
    else:
        shutil.copy2(example, source)
        with h5py.File(source, "r+") as file:
            group = file[generate.GROUP]
            values = group["temperature"][()]
            del group["temperature"]
            group.create_dataset("temperature", data=values.astype(">f4"))
    dataset = workflow.dataset.model_copy(update={"source": str(source)})
    with pytest.raises(ContractError) as caught:
        list(build_reader(dataset, workflow.reading.batch_rows).batches())
    assert str(caught.value).endswith("column=temperature: dtype >f4, expected float32")


def truncated(fmt: str, example: Path, directory: Path) -> Path:
    """A copy of the example cut so that reading it fails in the library, deterministically."""
    if fmt == "npy":
        target = directory / "sensors_npy"
        target.mkdir()
        for file in example.iterdir():
            (target / file.name).write_bytes(file.read_bytes()[:20] if file.stem == "time_ns" else file.read_bytes())
        return target
    raw = example.read_bytes()
    if fmt == "csv":  # cut after the first field of the third line: that row lacks fields
        lines = raw.split(b"\n")
        raw = b"\n".join(lines[:2]) + b"\n" + lines[2].split(b",")[0]
    elif fmt == "jsonl":  # cut inside the second row's object
        lines = raw.split(b"\n")
        raw = lines[0] + b"\n" + lines[1][: len(lines[1]) // 2]
    else:
        raw = raw[: len(raw) // 2]
    target = directory / example.name
    target.write_bytes(raw)
    return target


def foreign(fmt: str, examples: Path, directory: Path) -> Path:
    """A file of another kind under the reader's expected name."""
    target = directory / generate.FILES[fmt]
    if fmt == "csv":  # lines of differing field counts; a binary file may parse as a CSV with a garbage header
        target.write_text("a,b,c\n1,2\n3,4,5,6\n", encoding="utf-8")
    elif fmt == "npy":
        target.mkdir()
        for name in generate.COLUMNS:
            (target / f"{name}.npy").write_bytes((examples / "sensors.csv").read_bytes())
    else:
        source = examples / ("sensors.parquet" if fmt == "jsonl" else "sensors.csv")
        target.write_bytes(source.read_bytes())
    return target


def wrapped(fmt: str, workflow_dataset: DatasetSection, source: Path) -> ReaderError:
    dataset = workflow_dataset.model_copy(update={"source": str(source)})
    with pytest.raises(ReaderError) as caught:
        list(build_reader(dataset, 65536).batches())
    assert isinstance(caught.value.__cause__, REGISTRY[fmt].LIBRARY_ERRORS), type(caught.value.__cause__)
    return caught.value


@pytest.mark.parametrize("fmt", FORMATS)
def test_truncated_file_is_a_wrapped_library_error(fmt: str, load_example: LoadExample, tmp_path: Path) -> None:
    workflow = load_example(fmt)
    error = wrapped(fmt, workflow.dataset, truncated(fmt, Path(workflow.dataset.source).resolve(), tmp_path))
    assert str(error).startswith(f"source={tmp_path}")


@pytest.mark.parametrize("fmt", FORMATS)
def test_foreign_file_is_a_wrapped_library_error(fmt: str, load_example: LoadExample, tmp_path: Path) -> None:
    """The error names the configured source: the file, or the NPY directory, whose files are read in lockstep."""
    workflow = load_example(fmt)
    source = foreign(fmt, Path("data/example").resolve(), tmp_path)
    assert wrapped(fmt, workflow.dataset, source).location.source == str(source)


@pytest.mark.parametrize("fmt", ["csv", "jsonl"])
def test_unparseable_value_is_a_wrapped_library_error(fmt: str, load_example: LoadExample, tmp_path: Path) -> None:
    workflow = load_example(fmt)
    lines = Path(workflow.dataset.source).read_text(encoding="utf-8").splitlines()
    if fmt == "csv":
        lines[5] = lines[5].replace(lines[5].split(",")[2], "warm", 1)
    else:
        lines[5] = '{"time_ns": 1, "sensor_id": 0, "temperature": "warm", "pressure": 1.0, "humidity": 1.0}'
    source = tmp_path / Path(workflow.dataset.source).name
    source.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    wrapped(fmt, workflow.dataset, source)


def test_oserror_while_finding_the_files_is_wrapped(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    denied = PermissionError(13, "Access is denied")

    def refuse(self: Reader) -> list[Path]:
        raise denied

    monkeypatch.setattr(Hdf5Reader, "_find", refuse)
    with pytest.raises(ReaderError) as caught:
        reader("hdf5", tmp_path / "sensors.h5").resolve()
    assert caught.value.__cause__ is denied
    assert str(caught.value).startswith(f"source={tmp_path / 'sensors.h5'} batch=0 rows=0-?: cannot search the source")


@pytest.mark.parametrize("memory_map", [False, True])
def test_npy_format_version_2(memory_map: bool, tmp_path: Path, read_all: ReadAll) -> None:
    directory = write("npy", tmp_path, mixed())
    with (directory / "ratio.npy").open("wb") as file:
        numpy.lib.format.write_array(file, mixed()["ratio"], version=(2, 0))
    assert_same_arrays(read_all(reader("npy", directory, memory_map=memory_map)), mixed())


def test_npy_unsupported_format_version(tmp_path: Path) -> None:
    directory = write("npy", tmp_path, mixed())
    raw = bytearray((directory / "ratio.npy").read_bytes())
    raw[6:8] = bytes([4, 0])
    (directory / "ratio.npy").write_bytes(bytes(raw))
    error = read_error("npy", directory)
    assert str(error).endswith("column=ratio: unsupported .npy format version (4, 0)")
    assert error.__cause__ is None


def test_hdf5_group_option_naming_a_dataset(tmp_path: Path) -> None:
    source = write("hdf5", tmp_path, mixed())
    error = read_error("hdf5", source, group=f"{generate.GROUP}/ratio")
    assert str(error).endswith(f"rows=0-?: '{generate.GROUP}/ratio' is not a group")


def test_root_tree_option_naming_another_object(tmp_path: Path) -> None:
    source = write("root", tmp_path, mixed())
    with uproot.update(source) as file:
        file["histogram"] = np.histogram(mixed()["ratio"])
    error = read_error("root", source, tree="histogram")
    assert str(error).endswith("rows=0-?: 'histogram' is not a tree")


def test_record_batch_lacking_a_contract_column(tmp_path: Path) -> None:
    """Projection and `require_columns` normally rule this out; the conversion still refuses to guess."""
    parquet = reader("parquet", tmp_path / "unused.parquet")
    arrays = mixed()
    del arrays["level"]
    record = pa.record_batch(list(arrays.values()), names=list(arrays))
    with pytest.raises(ReaderError) as caught:
        parquet._to_arrays(record, parquet.location)
    assert str(caught.value).endswith("rows=0-49 column=level: column absent from the record batch")


@pytest.mark.parametrize(
    ("chunks", "batch_rows", "units"),
    [({"time_ns": 10}, 25, [20, 20, 10]), ({"time_ns": 10, "ratio": 7}, 25, [25, 25]), ({}, 30, [30, 20])],
)
def test_hdf5_reads_whole_chunks_when_every_column_shares_one_chunk_length(
    chunks: dict[str, int], batch_rows: int, units: list[int], tmp_path: Path, read_all: ReadAll
) -> None:
    """Every dataset chunked alike: units are whole multiples of the chunk length near `batch_rows`; chunked unequally
    or contiguous: units of `batch_rows`."""
    source = tmp_path / "chunked.h5"
    with h5py.File(source, "w") as file:
        group = file.create_group(generate.GROUP)
        for name, array in mixed().items():
            length = chunks.get(name, chunks.get("time_ns"))
            group.create_dataset(name, data=array, chunks=(length,) if length else None)
    hdf5 = reader("hdf5", source, batch_rows)
    assert [batch.rows for batch in hdf5.batches()] == units
    assert_same_arrays(read_all(hdf5), mixed())
