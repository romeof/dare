"""`pipeline.py` end to end on the example data (criteria 4 and 7): the hand-derived oracle, exit codes, the run
summary, the error boundary and `--force`."""

import json
import logging
from collections.abc import Callable
from pathlib import Path
from typing import Any

import luigi
import pytest
from luigi.execution_summary import LuigiRunResult, LuigiStatusCode

import pipeline
from dare import atomic
from dare.constants import REPORT_FILE

ORACLE = {
    "rows_in": 2000,
    "rows_out": 1992,
    "drops": {
        "missing.temperature": 3,
        "ordering.sensor_id.duplicate": 1,
        "ordering.sensor_id.out_of_order": 1,
        "range.pressure": 1,
        "range.temperature": 2,
    },
    "fills": {"pressure": 2},
    "first_rows": {
        "missing.pressure": [300, 301],
        "missing.temperature": [100, 101, 102],
        "ordering.sensor_id.duplicate": [1100],
        "ordering.sensor_id.out_of_order": [1301],
        "range.pressure": [900],
        "range.temperature": [700, 701],
    },
}


def run(repo_root: Path, out: Path, *extra: str) -> int:
    configs = repo_root / "configs"
    args = ["--config", str(configs / "workflow.yaml"), "--overlay", str(configs / "formats" / "hdf5.yaml")]
    return pipeline.main([*args, "--set", f"outputs.root={out.as_posix()}", *extra])


def summary(caplog: pytest.LogCaptureFixture) -> list[str]:
    lines = [record.getMessage() for record in caplog.records if record.name == "pipeline"]
    caplog.clear()
    return [" ".join(line.split()[:2]) for line in lines]


def test_oracle_reruns_and_the_reuse_demo(repo_root: Path, tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    """The report equals the oracle derived by hand from the generator's fixed defects (`scripts/generate.py`).

    The example holds one block of 2,000 rows; row r holds timestamp r // 4 of sensor r % 4, and every random value lies
    inside the range rules. Rules apply family by family (missing, range, ordering), in configuration order within a
    family, and each rule sees only the rows that survived every earlier rule: a row is attributed to the first rule
    that drops it, a fill acts and counts only on surviving rows, later rules see the filled value, and a row dropped
    by any rule never raises its key's running maximum.

        rows 100-102  temperature NaN    missing.temperature = drop        3 drops
        rows 300-301  pressure NaN       missing.pressure = fill 1013.25   2 fills, no drop
        row  500      humidity NaN       missing.humidity = keep           kept, NaN in the output
        rows 700-701  temperature 120    range.temperature [-40, 85]       2 drops
        row  900      pressure 2000      range.pressure [900, 1100]        1 drop
        row  1100     sensor 0, timestamp 275 set to 274 (row 1096's)      ordering duplicate, 1 drop
        row  1301     sensor 1, timestamp 325 set to 320, below 324        ordering out of order, 1 drop

    No defect row is dropped by an earlier rule, so rows out = 2000 - 3 - 2 - 1 - 1 - 1 = 1992. Then an identical rerun
    skips both tasks, and a rerun with a tighter temperature range skips Reading and reruns Preprocessing.
    """
    out = tmp_path / "out"
    assert run(repo_root, out) == 0
    assert summary(caplog) == ["Reading ran:", "Preprocessing ran:"]
    (report_file,) = (out / "preprocessing").glob(f"*/{REPORT_FILE}")
    assert json.loads(report_file.read_text(encoding="utf-8")) == ORACLE

    assert run(repo_root, out) == 0
    assert summary(caplog) == ["Reading skipped:", "Preprocessing skipped:"]

    demo = str(repo_root / "configs" / "demo" / "tighter-range.yaml")
    assert run(repo_root, out, "--overlay", demo) == 0
    assert summary(caplog) == ["Reading skipped:", "Preprocessing ran:"]


def assert_one_located_error(caplog: pytest.LogCaptureFixture, capsys: pytest.CaptureFixture[str], text: str) -> None:
    errors = [record for record in caplog.records if record.levelno >= logging.ERROR]
    assert [record.getMessage() for record in errors] == [text]
    assert errors[0].exc_info is None
    assert "Traceback" not in capsys.readouterr().err


def test_config_error_is_one_located_line(
    repo_root: Path, tmp_path: Path, caplog: pytest.LogCaptureFixture, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as caught:
        run(repo_root, tmp_path / "out", "--set", "reading.batch_rows=0")
    assert caught.value.code == 1
    assert_one_located_error(caplog, capsys, "--set: reading.batch_rows: Input should be greater than 0")
    assert not (tmp_path / "out").exists()


def test_missing_source_is_one_located_line(
    repo_root: Path, tmp_path: Path, caplog: pytest.LogCaptureFixture, capsys: pytest.CaptureFixture[str]
) -> None:
    absent = (tmp_path / "absent.h5").as_posix()
    with pytest.raises(SystemExit) as caught:
        run(repo_root, tmp_path / "out", "--set", f"dataset.source={absent}")
    assert caught.value.code == 1
    assert_one_located_error(caplog, capsys, f"source={absent} batch=0 rows=0-?: source not found: no file to read")
    assert not (tmp_path / "out").exists()


def test_success_after_a_retry_exits_0(repo_root: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """With retries enabled in a luigi.cfg, a run whose failed tasks all succeeded in a retry reports
    SUCCESS_WITH_RETRY: a success."""
    build: Callable[..., LuigiRunResult] = luigi.build

    def retried(*args: Any, **kwargs: Any) -> LuigiRunResult:
        result: LuigiRunResult = build(*args, **kwargs)
        assert result.status is LuigiStatusCode.SUCCESS
        result.status = LuigiStatusCode.SUCCESS_WITH_RETRY
        return result

    monkeypatch.setattr(luigi, "build", retried)
    assert run(repo_root, tmp_path / "out") == 0


def test_failure_inside_a_task_exits_1(repo_root: Path, tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    corrupt = tmp_path / "corrupt.h5"
    corrupt.write_bytes(b"not an hdf5 file")
    assert run(repo_root, tmp_path / "out", "--set", f"dataset.source={corrupt.as_posix()}") == 1
    assert summary(caplog) == ["Reading incomplete:", "Preprocessing incomplete:"]
    assert not (tmp_path / "out" / "reading").exists() or not any((tmp_path / "out" / "reading").iterdir())


def test_force_failing_its_second_removal_leaves_whole_targets(
    repo_root: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    out = tmp_path / "out"
    assert run(repo_root, out) == 0
    (reading_dir,) = (out / "reading").iterdir()
    (preprocessing_dir,) = (out / "preprocessing").iterdir()
    remove = atomic.remove_directory
    calls: list[Path] = []
    error = PermissionError(13, "a file is held open")

    def second_fails(target: Path) -> None:
        calls.append(target)
        if len(calls) == 2:
            raise error
        remove(target)

    monkeypatch.setattr(atomic, "remove_directory", second_fails)
    with pytest.raises(PermissionError) as caught:
        run(repo_root, out, "--force")
    assert caught.value is error
    assert calls == [preprocessing_dir, reading_dir]
    assert not preprocessing_dir.exists()
    assert sorted(path.name for path in reading_dir.iterdir()) == ["data.parquet", "manifest.json"]

    monkeypatch.undo()
    caplog.clear()
    assert run(repo_root, out) == 0
    assert summary(caplog) == ["Reading skipped:", "Preprocessing ran:"]
