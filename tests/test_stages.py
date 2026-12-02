"""The stages without Luigi (criteria 5, 6 and 8): outputs identical for any batch size, byte-identical reruns, and a
failure in the producer or the consumer of either stage re-raising the original exception, leaving no target, no
temporary directory and no thread."""

import hashlib
import json
import math
import os
import shutil
import threading
from collections.abc import Generator, Iterable
from pathlib import Path
from typing import Any, ClassVar

import generate
import numpy as np
import pytest
from helpers import LoadExample, ReadAll, Register, assert_same_arrays, stored_digest
from numpy.typing import NDArray

from dare import keys
from dare.constants import REPORT_FILE
from dare.contract import Batch
from dare.errors import ReaderError
from dare.provenance import Manifest
from dare.readers import Reader
from dare.rules import BatchCounts, RuleSet
from dare.schema import Column, DatasetSection, PreprocessingSection, StreamSection, Workflow
from dare.stages import run_preprocessing, run_reading
from dare.storage import DATA_DIR, PART_ROW_GROUPS, open_intermediate

BATCH_SIZES = [1, 7, 1000, 65536]


class ReadFailure(Exception):
    pass


class ConsumeFailure(Exception):
    pass


class FailingReader(Reader):
    """Yields the example dataset in units of 100 rows and raises `error` instead of the fourth unit."""

    name = "failing"
    error: ClassVar[BaseException] = ReadFailure("unit 3 cannot be read")

    def _find(self) -> list[Path]:
        return [Path(self.source)]

    def _iter_raw(self) -> Generator[dict[str, NDArray[Any]], None, None]:
        data = generate.dataset()
        for index, start in enumerate(range(0, generate.BLOCK_ROWS, 100)):
            if index == 3:
                raise type(self).error
            yield {name: array[start : start + 100] for name, array in data.items()}


def sized(workflow: Workflow, batch_rows: int, prefetch: int = 0) -> tuple[StreamSection, PreprocessingSection]:
    update = {"batch_rows": batch_rows, "prefetch_batches": prefetch}
    return workflow.reading.model_copy(update=update), workflow.preprocessing.model_copy(update=update)


def fingerprinted_reading(dataset: DatasetSection, reading: StreamSection, target: Path) -> Manifest:
    """`run_reading` with the input fingerprint taken just before, as the Reading task takes it for its key."""
    return run_reading(dataset, reading, target, keys.input_fingerprint(dataset, reading))


def both(workflow: Workflow, root: Path, batch_rows: int, prefetch: int = 0) -> tuple[Path, Path]:
    reading, preprocessing = sized(workflow, batch_rows, prefetch)
    reading_dir, preprocessing_dir = root / "reading", root / "preprocessing"
    fingerprinted_reading(workflow.dataset, reading, reading_dir)
    run_preprocessing(reading_dir, workflow.dataset.columns, preprocessing, preprocessing_dir)
    return reading_dir, preprocessing_dir


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_outputs_are_identical_for_any_batch_size(load_example: LoadExample, read_all: ReadAll, tmp_path: Path) -> None:
    workflow = load_example("hdf5")
    columns = workflow.dataset.columns

    def values(directory: Path) -> dict[str, NDArray[Any]]:
        return read_all(open_intermediate(directory, columns, workflow.preprocessing.batch_rows))

    results = [both(workflow, tmp_path / str(size), size) for size in BATCH_SIZES]
    first_reading, first_preprocessing = results[0]
    report = json.loads((first_preprocessing / REPORT_FILE).read_text(encoding="utf-8"))
    assert report["rows_out"] == 1992
    # One row group per batch of one row: the parts close every PART_ROW_GROUPS row groups.
    assert len(list((first_reading / DATA_DIR).iterdir())) == math.ceil(2000 / PART_ROW_GROUPS)
    assert len(list((first_preprocessing / DATA_DIR).iterdir())) == math.ceil(1992 / PART_ROW_GROUPS)
    for reading_dir, preprocessing_dir in results[1:]:
        assert_same_arrays(values(reading_dir), values(first_reading))
        assert_same_arrays(values(preprocessing_dir), values(first_preprocessing))
        assert json.loads((preprocessing_dir / REPORT_FILE).read_text(encoding="utf-8")) == report


@pytest.mark.parametrize("prefetch", [0, 2])
def test_rerun_outputs_are_byte_identical(load_example: LoadExample, tmp_path: Path, prefetch: int) -> None:
    workflow = load_example("hdf5")
    first = both(workflow, tmp_path / "first", 512, prefetch)
    second = both(workflow, tmp_path / "second", 512, prefetch)
    for one, other in zip(first, second, strict=True):
        assert stored_digest(one) == stored_digest(other)
    assert sha256(first[1] / REPORT_FILE) == sha256(second[1] / REPORT_FILE)


def assert_clean(target: Path) -> None:
    assert not target.exists()
    assert [path.name for path in target.parent.iterdir() if ".tmp-" in path.name] == []


@pytest.fixture
def threads() -> Generator[None, None, None]:
    before = set(threading.enumerate())
    yield
    assert set(threading.enumerate()) <= before


@pytest.mark.usefixtures("threads")
@pytest.mark.parametrize("prefetch", [0, 2])
def test_producer_failure_in_reading(
    load_example: LoadExample, register: Register, tmp_path: Path, prefetch: int
) -> None:
    register(FailingReader)
    workflow = load_example("hdf5")
    dataset = workflow.dataset.model_copy(update={"reader": "failing", "source": str(generate.__file__), "options": {}})
    target = tmp_path / "reading"
    with pytest.raises(ReadFailure) as caught:
        fingerprinted_reading(dataset, sized(workflow, 64, prefetch)[0], target)
    assert caught.value is FailingReader.error
    assert_clean(target)


@pytest.mark.usefixtures("threads")
@pytest.mark.parametrize("prefetch", [0, 2])
def test_consumer_failure_in_reading(
    load_example: LoadExample, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, prefetch: int
) -> None:
    error = ConsumeFailure("disk full")

    def write_intermediate(batches: Iterable[Batch], directory: Path, columns: tuple[Column, ...]) -> int:
        for count, _ in enumerate(batches, 1):
            if count == 3:
                raise error
        return 0

    monkeypatch.setattr("dare.stages.write_intermediate", write_intermediate)
    workflow = load_example("hdf5")
    target = tmp_path / "reading"
    with pytest.raises(ConsumeFailure) as caught:
        fingerprinted_reading(workflow.dataset, sized(workflow, 64, prefetch)[0], target)
    assert caught.value is error
    assert_clean(target)


@pytest.mark.usefixtures("threads")
@pytest.mark.parametrize("prefetch", [0, 2])
def test_producer_failure_in_preprocessing(
    load_example: LoadExample, register: Register, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, prefetch: int
) -> None:
    register(FailingReader)
    workflow = load_example("hdf5")
    reading_dir, _ = both(workflow, tmp_path / "ok", 64)

    def open_intermediate(directory: Path, columns: tuple[Column, ...], batch_rows: int) -> Reader:
        return FailingReader(str(directory / DATA_DIR), FailingReader.Options(), columns, batch_rows)

    monkeypatch.setattr("dare.stages.open_intermediate", open_intermediate)
    target = tmp_path / "preprocessing"
    with pytest.raises(ReadFailure) as caught:
        run_preprocessing(reading_dir, workflow.dataset.columns, sized(workflow, 64, prefetch)[1], target)
    assert caught.value is FailingReader.error
    assert_clean(target)


@pytest.mark.usefixtures("threads")
@pytest.mark.parametrize("prefetch", [0, 2])
def test_consumer_failure_in_preprocessing(
    load_example: LoadExample, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, prefetch: int
) -> None:
    workflow = load_example("hdf5")
    reading_dir, _ = both(workflow, tmp_path / "ok", 64)
    error = ConsumeFailure("rule failed")
    apply = RuleSet.apply
    calls = []

    def failing_apply(self: RuleSet, batch: Batch, offset: int) -> tuple[Batch, BatchCounts]:
        calls.append(offset)
        if len(calls) == 3:
            raise error
        return apply(self, batch, offset)

    monkeypatch.setattr(RuleSet, "apply", failing_apply)
    target = tmp_path / "preprocessing"
    with pytest.raises(ConsumeFailure) as caught:
        run_preprocessing(reading_dir, workflow.dataset.columns, sized(workflow, 64, prefetch)[1], target)
    assert caught.value is error
    assert_clean(target)
    assert np.array_equal(calls, [0, 64, 128])


def changed_input_error(
    dataset: DatasetSection, reading: StreamSection, target: Path, fingerprint: "tuple[keys.InputStat, ...]"
) -> str:
    """The located error of a Reading build whose input no longer matches `fingerprint`; nothing is published."""
    with pytest.raises(ReaderError) as caught:
        run_reading(dataset, reading, target, fingerprint)
    assert_clean(target)
    return str(caught.value)


def test_an_input_modified_after_its_fingerprint_fails_the_build(load_example: LoadExample, tmp_path: Path) -> None:
    workflow = load_example("hdf5")
    source = Path(shutil.copy2(workflow.dataset.source, tmp_path / "sensors.h5"))
    dataset = workflow.dataset.model_copy(update={"source": str(source)})
    fingerprint = keys.input_fingerprint(dataset, workflow.reading)
    before = source.stat()
    os.utime(source, ns=(before.st_atime_ns, before.st_mtime_ns + 10**9))
    after = source.stat()
    assert changed_input_error(dataset, workflow.reading, tmp_path / "reading", fingerprint) == (
        f"source={source.resolve()} batch=0 rows=0-?: the input changed during the run: size {before.st_size}, "
        f"mtime_ns {before.st_mtime_ns} -> size {after.st_size}, mtime_ns {after.st_mtime_ns}"
    )


def test_an_input_vanished_after_its_fingerprint_fails_the_build(load_example: LoadExample, tmp_path: Path) -> None:
    workflow = load_example("hdf5")
    absent = str((tmp_path / "absent.h5").resolve())
    fingerprint = (*keys.input_fingerprint(workflow.dataset, workflow.reading), keys.InputStat(absent, 7, 11))
    error = changed_input_error(workflow.dataset, workflow.reading, tmp_path / "reading", fingerprint)
    assert error == f"source={absent} batch=0 rows=0-?: the input changed during the run: size 7, mtime_ns 11 -> absent"


def test_a_part_added_after_the_fingerprint_fails_the_build(load_example: LoadExample, tmp_path: Path) -> None:
    workflow = load_example("parquet")
    parts = tmp_path / "parts"
    parts.mkdir()
    for name in ("part-0.parquet", "part-1.parquet"):
        shutil.copy2(workflow.dataset.source, parts / name)
    dataset = workflow.dataset.model_copy(update={"source": str(parts)})
    fingerprint = keys.input_fingerprint(dataset, workflow.reading)
    added = Path(shutil.copy2(workflow.dataset.source, parts / "part-2.parquet")).resolve()
    stat = added.stat()
    assert changed_input_error(dataset, workflow.reading, tmp_path / "reading", fingerprint) == (
        f"source={added} batch=0 rows=0-?: the input changed during the run: absent -> size {stat.st_size}, "
        f"mtime_ns {stat.st_mtime_ns}"
    )
