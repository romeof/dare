"""A new format without touching the package (criterion 2): a reader for `.rle`, a run-length text format that exists
only in this test, is registered here and runs through the full pipeline."""

import json
from collections.abc import Generator
from pathlib import Path
from typing import Any

import generate
import numpy as np
import pytest
from helpers import ReadAll, Register, assert_same_arrays
from numpy.typing import NDArray

import pipeline
from dare.constants import REPORT_FILE
from dare.errors import ConfigError
from dare.readers import build_reader, register_reader
from dare.readers.base import SingleFileReader, require_columns
from dare.schema import Column, DatasetSection, Dtype, Role


class RleReader(SingleFileReader):
    """`.rle`: a header line of column names, then one line per run, `<count> <value> <value> ...`: `count`
    identical rows."""

    name = "rle"
    LIBRARY_ERRORS = (ValueError,)  # a malformed count or value

    def _iter_raw(self) -> Generator[dict[str, NDArray[Any]], None, None]:
        with self._file().open(encoding="utf-8") as file:
            names = file.readline().split()
            require_columns(names, self.columns, self.location)
            runs: list[list[str]] = []
            for line in file:
                runs.append(line.split())
                if len(runs) == self.batch_rows:
                    yield self._expand(runs, names)
                    runs = []
            if runs:
                yield self._expand(runs, names)

    def _expand(self, runs: list[list[str]], names: list[str]) -> dict[str, NDArray[Any]]:
        counts = np.array([int(run[0]) for run in runs])
        arrays = {}
        for column in self.columns:
            texts = [run[1 + names.index(column.name)] for run in runs]
            parsed = np.array(texts, dtype=np.float64 if column.numpy_dtype.kind == "f" else column.numpy_dtype)
            arrays[column.name] = np.repeat(parsed.astype(column.numpy_dtype), counts)
        return arrays


def write_rle(path: Path, arrays: dict[str, NDArray[Any]], counts: list[int] | None = None) -> Path:
    texts = [array.astype(str) for array in arrays.values()]
    runs = counts or [1] * len(texts[0])
    lines = [" ".join(arrays), *(" ".join([str(count), *(text[i] for text in texts)]) for i, count in enumerate(runs))]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def test_runs_expand_to_rows(register: Register, tmp_path: Path, read_all: ReadAll) -> None:
    register(RleReader)
    columns = (
        Column(name="time_ns", dtype=Dtype.INT64, role=Role.TIME),
        Column(name="level", dtype=Dtype.FLOAT32, role=Role.VALUE, nullable=True),
    )
    source = write_rle(
        tmp_path / "runs.rle", {"level": np.array([1.5, np.nan]), "time_ns": np.array([7, 9])}, counts=[3, 2]
    )
    reader = build_reader(DatasetSection(reader="rle", source=str(source), columns=columns), 2)
    expected: dict[str, NDArray[Any]] = {
        "time_ns": np.array([7, 7, 7, 9, 9], dtype=np.int64),
        "level": np.array([1.5, 1.5, 1.5, np.nan, np.nan], dtype=np.float32),
    }
    assert_same_arrays(read_all(reader), expected)


def test_test_only_format_runs_through_the_full_pipeline(
    register: Register, repo_root: Path, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    register(RleReader)
    source = write_rle(tmp_path / "sensors.rle", generate.dataset())
    overlay = tmp_path / "rle.yaml"
    overlay.write_text(json.dumps({"dataset": {"reader": "rle", "source": source.as_posix()}}), encoding="utf-8")
    out = tmp_path / "out"
    args = ["--config", str(repo_root / "configs" / "workflow.yaml"), "--overlay", str(overlay)]
    assert pipeline.main([*args, "--set", f"outputs.root={out.as_posix()}"]) == 0
    (report,) = (out / "preprocessing").glob(f"*/{REPORT_FILE}")
    result = json.loads(report.read_text(encoding="utf-8"))
    assert (result["rows_in"], result["rows_out"]) == (2000, 1992)


class _Minimal(SingleFileReader):
    name = "minimal"

    def _iter_raw(self) -> Generator[dict[str, NDArray[Any]], None, None]:
        yield {}


def test_registration_refuses_a_duplicate_name() -> None:
    duplicate = type("Duplicate", (_Minimal,), {"name": "hdf5"})
    with pytest.raises(ValueError, match="'hdf5' is already registered"):
        register_reader(duplicate)


def test_a_duplicate_of_an_unloaded_builtin_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    """A built-in reader's name is refused to any other class, its module loaded or not: here no reader is registered,
    and a registration that should have been refused lands in the patched registry, which teardown discards."""
    monkeypatch.setattr("dare.readers.registry.REGISTRY", {})
    duplicate = type("Duplicate", (_Minimal,), {"name": "root"})
    with pytest.raises(ValueError, match="'root' is already registered"):
        register_reader(duplicate)


def test_registration_refuses_a_duplicate_plugin_name(register: Register) -> None:
    """A plugin's name, once registered, is refused to any other class."""
    register(type("First", (_Minimal,), {"name": "twice"}))
    with pytest.raises(ValueError, match="'twice' is already registered by First"):
        register(type("Second", (_Minimal,), {"name": "twice"}))


def test_the_unknown_reader_message_lists_a_registered_plugin(register: Register) -> None:
    register(type("Plugin", (_Minimal,), {"name": "plugin"}))
    columns = (Column(name="time_ns", dtype=Dtype.INT64, role=Role.TIME),)
    with pytest.raises(ConfigError, match="registered readers: .*plugin"):
        build_reader(DatasetSection(reader="absent", source="absent", columns=columns), 1)


@pytest.mark.parametrize("errors", [[ValueError], (ValueError, Exception), (BaseException,), ("ValueError",)])
def test_registration_refuses_broad_or_malformed_library_errors(errors: object) -> None:
    broad = type("Broad", (_Minimal,), {"name": "broad", "LIBRARY_ERRORS": errors})
    with pytest.raises(ValueError, match="must be a tuple of specific Exception subclasses"):
        register_reader(broad)


@pytest.mark.parametrize("method", ["resolve", "batches"])
def test_registration_refuses_an_override_of_a_final_method(method: str, register: Register) -> None:
    """`typing.final` binds only the type checker; registration keeps a reader from bypassing the shared checks."""
    override = type("Override", (_Minimal,), {"name": "override", method: lambda self: ()})
    with pytest.raises(ValueError, match=rf"Override must not override the final method\(s\) Reader\.{method}$"):
        register(override)
