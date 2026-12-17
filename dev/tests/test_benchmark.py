"""`dev/scripts/benchmark.py` wiring (criterion 17): a scale-1 run in seconds that reaches every cell kind; never a
measurement. A failing cell shows the child's own error, a cell with the wrong row count ends the run, `--batch-rows`
reaches the stages, and the prefetch rule picks the lowest depth unless another leads by at least 5 %."""

import subprocess
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import benchmark
import pyarrow.parquet as pq
import pytest

from dare.storage import DATA_DIR

SCALE_ONE = ["--scales", "1", "--formats", "parquet", "--prefetch", "0"]


def test_scale_one_wiring(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert benchmark.main(["--data", str(tmp_path), *SCALE_ONE]) == 0
    out = capsys.readouterr().out
    assert "| reader | parquet | 1 | 2000 | 0 |" in out
    assert "| task | Reading | 1 | 2000 | 0 |" in out
    assert "| task | Preprocessing | 1 | 1992 | 0 |" in out
    assert (tmp_path / "scale-1" / "sensors.h5").is_file()  # the task input is generated besides --formats
    assert "| Peak RSS (MiB) |" in out
    assert "MB" not in out  # memory is measured in units of 2^20 bytes


def test_batch_rows_reach_both_stages(tmp_path: Path) -> None:
    assert benchmark.main(["--data", str(tmp_path), *SCALE_ONE, "--batch-rows", "500"]) == 0
    (part,) = (tmp_path / "scale-1" / "reading-0" / DATA_DIR).iterdir()
    assert pq.ParquetFile(part).num_row_groups == 4
    (part,) = (tmp_path / "scale-1" / "preprocessing-0" / DATA_DIR).iterdir()
    assert pq.ParquetFile(part).num_row_groups == 4
    with pytest.raises(SystemExit):
        benchmark.main(["--data", str(tmp_path), *SCALE_ONE, "--batch-rows", "0"])


def test_a_wrong_row_count_ends_the_run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    result = {"rows": 1999.0, "wall_s": 0.1, "peak_rss_mib": 90.0}
    monkeypatch.setattr(benchmark, "_child", lambda *args: result)
    with pytest.raises(SystemExit, match="reader parquet, scale 1, prefetch 0: 1999 rows, expected 2000"):
        benchmark.main(["--data", str(tmp_path), *SCALE_ONE])


def test_parent_paths_with_faked_cells(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The parent alone, each cell answering its kind's known rows: the memory-mapped cells, an existing task target
    removed before its cell, and the faster-prefetch lines of a run comparing two depths. No child process starts."""

    def cell(
        kind: str, fmt: str, source: Path, depth: int, target: Path | None, options: Sequence[str], rows: int | None
    ) -> dict[str, float]:
        assert target is None or not target.exists()
        return {"rows": 1992.0 if kind == "preprocessing" else 2000.0, "wall_s": 0.1, "peak_rss_mib": 90.0}

    monkeypatch.setattr(benchmark, "_child", cell)
    (tmp_path / "scale-1" / "reading-0").mkdir(parents=True)
    args = ["--data", str(tmp_path), "--scales", "1", "--formats", "arrow", "npy", "--prefetch", "0", "2"]
    assert benchmark.main(args) == 0
    out = capsys.readouterr().out
    assert "| reader | arrow (memory map) | 1 | 2000 | 2 |" in out
    assert "| reader | npy (memory map) | 1 | 2000 | 0 |" in out
    assert "Faster prefetch at scale 1 (a lead under 5% is a tie, which keeps the lowest):" in out
    assert "- task Preprocessing: 0 (0: 0.100 s, 2: 0.100 s)" in out


def test_data_is_required(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as caught:
        benchmark.main(["--scales", "1"])
    assert caught.value.code == 2
    assert "--data is required" in capsys.readouterr().err


def test_a_failing_cell_shows_its_own_error(tmp_path: Path) -> None:
    with pytest.raises(subprocess.CalledProcessError) as caught:
        benchmark._child("reader", "parquet", tmp_path / "absent.parquet", 0, None, (), None)
    (note,) = caught.value.__notes__
    assert "ReaderError" in note
    assert "source not found: no file to read" in note


def test_a_cell_without_a_result_within_its_bound_ends_the_run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def no_result(command: list[str], **kwargs: Any) -> None:
        raise subprocess.TimeoutExpired(command, kwargs["timeout"])

    monkeypatch.setattr("benchmark.subprocess.run", no_result)
    with pytest.raises(SystemExit, match=f"no result within {benchmark.CELL_TIMEOUT_S} s; the cell was stopped"):
        benchmark._child("reader", "parquet", tmp_path / "sensors.parquet", 0, None, (), None)


def test_faster_prefetch_rule() -> None:
    assert benchmark.faster({0: 1.0, 2: 0.96}) == 0  # a lead under 5 % is a tie
    assert benchmark.faster({0: 1.0, 2: 0.90}) == 2
    assert benchmark.faster({0: 1.0, 2: 1.20}) == 0
