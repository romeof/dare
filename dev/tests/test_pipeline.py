"""`pipeline.py` end to end on the example data (criteria 4 and 7): the hand-derived oracle, exit codes, the run
summary, the error boundary and `--force`."""

import json
import logging
import shutil
from collections.abc import Callable
from pathlib import Path
from typing import Any

import generate
import luigi
import luigi.configuration
import numpy as np
import pytest
from helpers import LoadExample, another_process_publishes, run_pipeline, task_keys
from luigi.execution_summary import LuigiRunResult, LuigiStatusCode

import pipeline
from dare import atomic
from dare.constants import MANIFEST_FILE, REPORT_FILE
from dare.errors import ContractError, TargetError
from dare.storage import DATA_DIR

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


def summary(caplog: pytest.LogCaptureFixture) -> list[str]:
    lines = [record.getMessage() for record in caplog.records if record.name == "pipeline"]
    caplog.clear()
    return [" ".join(line.split()[:2]) for line in lines]


def task_errors(caplog: pytest.LogCaptureFixture) -> list[BaseException]:
    """The exceptions the ERROR records carry: Luigi's report of each failed task."""
    return [
        error
        for record in caplog.records
        if record.levelno >= logging.ERROR and record.exc_info and (error := record.exc_info[1]) is not None
    ]


def test_oracle_reruns_and_the_reuse_demo(repo_root: Path, tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    """The report equals the oracle derived by hand from the generator's fixed defects (`dev/scripts/generate.py`).

    The example holds one block of 2,000 rows; row r holds timestamp r // 4 of sensor r % 4, and every random value lies
    inside the range rules. Rules apply family by family (missing, range, ordering), in configuration order within a
    family, and each rule sees only the rows that survived every earlier rule: a row is attributed to the first rule
    that drops it, a fill acts and counts only on surviving rows, later rules see the filled value, and a row the
    ordering rule drops never raises its key's running maximum, while rows dropped by earlier rules never reach it.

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
    assert run_pipeline(repo_root, out) == 0
    assert summary(caplog) == ["Reading ran:", "Preprocessing ran:"]
    (report_file,) = (out / "preprocessing").glob(f"*/{REPORT_FILE}")
    assert json.loads(report_file.read_text(encoding="utf-8")) == ORACLE

    assert run_pipeline(repo_root, out) == 0
    assert summary(caplog) == ["Reading skipped:", "Preprocessing skipped:"]

    demo = str(repo_root / "configs" / "demo" / "tighter-range.yaml")
    assert run_pipeline(repo_root, out, "--overlay", demo) == 0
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
        run_pipeline(repo_root, tmp_path / "out", "--set", "reading.batch_rows=0")
    assert caught.value.code == 1
    assert_one_located_error(caplog, capsys, "--set: reading.batch_rows: Input should be greater than 0")
    assert not (tmp_path / "out").exists()


def test_missing_source_is_one_located_line(
    repo_root: Path, tmp_path: Path, caplog: pytest.LogCaptureFixture, capsys: pytest.CaptureFixture[str]
) -> None:
    absent = (tmp_path / "absent.h5").as_posix()
    with pytest.raises(SystemExit) as caught:
        run_pipeline(repo_root, tmp_path / "out", "--set", f"dataset.source={absent}")
    assert caught.value.code == 1
    assert_one_located_error(caplog, capsys, f"source={absent} batch=0 rows=0-?: source not found: no file to read")
    assert not (tmp_path / "out").exists()


@pytest.mark.parametrize("argv", [[], ["--config", "configs/workflow.yaml", "--bogus"]])
def test_usage_error_exits_2_with_the_usage_line(argv: list[str], capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as caught:
        pipeline.main(argv)
    assert caught.value.code == 2
    assert capsys.readouterr().err.startswith("usage:")


def test_json_logging_end_to_end(repo_root: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """Every stderr line is one JSON object, Luigi's records included at `luigi_level: INFO`, and a task's traceback
    sits in its record's `exception`."""
    json_logs = ("--set", "logging.format=json", "--set", "logging.luigi_level=INFO")
    assert run_pipeline(repo_root, tmp_path / "out", *json_logs) == 0
    records = [json.loads(line) for line in capsys.readouterr().err.splitlines()]
    assert any(record["logger"] == "luigi-interface" for record in records)
    summary_lines = [record["message"] for record in records if record["logger"] == "pipeline"]
    assert [" ".join(line.split()[:2]) for line in summary_lines] == ["Reading ran:", "Preprocessing ran:"]

    corrupt = tmp_path / "corrupt.h5"
    corrupt.write_bytes(b"not an hdf5 file")
    source = f"dataset.source={corrupt.as_posix()}"
    assert run_pipeline(repo_root, tmp_path / "failed", *json_logs, "--set", source) == 1
    records = [json.loads(line) for line in capsys.readouterr().err.splitlines()]
    assert any("ReaderError" in record.get("exception", "") for record in records)


def test_summary_lines_are_absent_at_warning(repo_root: Path, tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    assert run_pipeline(repo_root, tmp_path / "out", "--set", "logging.level=WARNING") == 0
    assert [record for record in caplog.records if record.name == "pipeline"] == []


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
    assert run_pipeline(repo_root, tmp_path / "out") == 0


def test_failure_inside_a_task_exits_1(repo_root: Path, tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    corrupt = tmp_path / "corrupt.h5"
    corrupt.write_bytes(b"not an hdf5 file")
    assert run_pipeline(repo_root, tmp_path / "out", "--set", f"dataset.source={corrupt.as_posix()}") == 1
    assert summary(caplog) == ["Reading incomplete:", "Preprocessing incomplete:"]
    assert not (tmp_path / "out" / "reading").exists() or not any((tmp_path / "out" / "reading").iterdir())


def test_force_failing_its_second_removal_leaves_whole_targets(
    repo_root: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    out = tmp_path / "out"
    assert run_pipeline(repo_root, out) == 0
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
        run_pipeline(repo_root, out, "--force")
    assert caught.value is error
    assert calls == [preprocessing_dir, reading_dir]
    assert not preprocessing_dir.exists()
    assert sorted(path.name for path in reading_dir.iterdir()) == ["data.parquet", "manifest.json"]

    monkeypatch.undo()
    caplog.clear()
    assert run_pipeline(repo_root, out) == 0
    assert summary(caplog) == ["Reading skipped:", "Preprocessing ran:"]


def test_a_run_whose_target_another_process_publishes_exits_1_reporting_its_own_work(
    repo_root: Path,
    load_example: LoadExample,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Another run on the same outputs root publishes Reading's target first (B-3): this run fails with a located
    `TargetError`, leaves no temporary directory, and reports the target as another process's, never as its own."""
    out = tmp_path / "out"
    reading_key, _ = task_keys(load_example("hdf5"))
    another_process_publishes(monkeypatch, out / "reading" / reading_key)
    assert run_pipeline(repo_root, out) == 1
    assert any(isinstance(error, TargetError) and "already exists" in str(error) for error in task_errors(caplog))
    lines = [record.getMessage() for record in caplog.records if record.name == "pipeline"]
    assert "published by another process during this run" in lines[0]
    assert summary(caplog) == ["Reading incomplete:", "Preprocessing incomplete:"]
    assert [path.name for path in (out / "reading").iterdir()] == [reading_key]


@pytest.mark.filterwarnings("ignore:This process .* is multi-threaded, use of fork:DeprecationWarning")
def test_task_copies_luigi_runs_under_parallel_scheduling_are_reported_as_ran(
    repo_root: Path, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Under `[core] parallel_scheduling`, as a luigi.cfg sets it, Luigi checks completeness in a pool of processes and
    runs the unpickled copies they return in this process: the summary recognises their work by task id. (Where the
    pool forks, Python warns that Luigi's keep-alive thread is running.)"""
    config = luigi.configuration.get_config()
    options = {"parallel_scheduling": "true", "parallel_scheduling_processes": "1"}
    for option, value in options.items():
        config.set("core", option, value)
    try:
        assert run_pipeline(repo_root, tmp_path / "out") == 0
    finally:
        for option in options:
            config.remove_option("core", option)
    assert summary(caplog) == ["Reading ran:", "Preprocessing ran:"]


def test_an_empty_reading_target_is_invalid(
    repo_root: Path, load_example: LoadExample, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A folder DARE did not publish counts as complete to Luigi: Preprocessing's schema check refuses it as a located
    error, the summary names it invalid, and the run exits 1."""
    out = tmp_path / "out"
    reading_key, _ = task_keys(load_example("hdf5"))
    (out / "reading" / reading_key).mkdir(parents=True)
    assert run_pipeline(repo_root, out) == 1
    assert any("source not found" in str(error) for error in task_errors(caplog))
    assert summary(caplog) == ["Reading invalid:", "Preprocessing incomplete:"]


def manifest_only_reading_target(repo_root: Path, load_example: LoadExample, tmp_path: Path) -> Path:
    """Reading's target under `tmp_path / "out"`, holding only the manifest of a complete run on another root."""
    first = tmp_path / "first"
    assert run_pipeline(repo_root, first) == 0
    reading_key, _ = task_keys(load_example("hdf5"))
    target = tmp_path / "out" / "reading" / reading_key
    target.mkdir(parents=True)
    shutil.copy2(first / "reading" / reading_key / MANIFEST_FILE, target)
    return target


def spy_publish(monkeypatch: pytest.MonkeyPatch) -> list[Path]:
    """The targets the stages publish, recorded call by call; every call still publishes."""
    calls: list[Path] = []

    def spy(target: Path, build: Callable[[Path], Any]) -> Any:
        calls.append(target)
        return atomic.publish_directory(target, build)

    monkeypatch.setattr("dare.stages.publish_directory", spy)
    return calls


def test_a_manifest_beside_an_empty_data_folder_fails_before_the_build(
    repo_root: Path,
    load_example: LoadExample,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    (manifest_only_reading_target(repo_root, load_example, tmp_path) / DATA_DIR).mkdir()
    calls = spy_publish(monkeypatch)
    caplog.clear()
    assert run_pipeline(repo_root, tmp_path / "out") == 1
    assert any("source not found" in str(error) for error in task_errors(caplog))
    assert summary(caplog) == ["Reading skipped:", "Preprocessing incomplete:"]
    assert calls == []


def test_a_single_file_intermediate_of_another_dtype_fails_before_the_build(
    repo_root: Path,
    load_example: LoadExample,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    data = manifest_only_reading_target(repo_root, load_example, tmp_path) / DATA_DIR
    generate.write_parquet(data, {**generate.COLUMNS, "temperature": np.dtype(np.float64)}, 0, [])
    calls = spy_publish(monkeypatch)
    caplog.clear()
    assert run_pipeline(repo_root, tmp_path / "out") == 1
    message = (
        f"source={data} batch=0 rows=0-? column=temperature: stored double (nullable=True), expected float "
        "(nullable=True)"
    )
    assert any(isinstance(error, ContractError) and str(error) == message for error in task_errors(caplog))
    assert summary(caplog) == ["Reading skipped:", "Preprocessing incomplete:"]
    assert calls == []


def test_a_reading_target_without_its_manifest_is_invalid(
    repo_root: Path, load_example: LoadExample, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    out = tmp_path / "out"
    assert run_pipeline(repo_root, out) == 0
    reading_key, preprocessing_key = task_keys(load_example("hdf5"))
    (out / "reading" / reading_key / MANIFEST_FILE).unlink()
    shutil.rmtree(out / "preprocessing" / preprocessing_key)
    caplog.clear()
    assert run_pipeline(repo_root, out) == 1
    assert any(isinstance(error, TargetError) and "no manifest at" in str(error) for error in task_errors(caplog))
    assert summary(caplog) == ["Reading invalid:", "Preprocessing incomplete:"]


def test_a_corrupt_manifest_is_one_located_error(
    repo_root: Path, load_example: LoadExample, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Reading's manifest, unparseable, fails Preprocessing, which reads it, and ends the run at the summary, which
    reads the skipped Reading's: one located line, no traceback."""
    out = tmp_path / "out"
    assert run_pipeline(repo_root, out) == 0
    reading_key, preprocessing_key = task_keys(load_example("hdf5"))
    manifest = out / "reading" / reading_key / MANIFEST_FILE
    manifest.write_bytes(b"{")
    shutil.rmtree(out / "preprocessing" / preprocessing_key)
    caplog.clear()
    with pytest.raises(SystemExit) as caught:
        run_pipeline(repo_root, out)
    assert caught.value.code == 1
    assert any(isinstance(error, TargetError) and "not a JSON file" in str(error) for error in task_errors(caplog))
    last = [record for record in caplog.records if record.levelno >= logging.ERROR][-1]
    assert last.name == "dare.cli"
    assert last.getMessage().startswith(f"{manifest}: not a JSON file: JSONDecodeError: ")
    assert last.exc_info is None


def test_an_empty_preprocessing_target_is_invalid(
    repo_root: Path, load_example: LoadExample, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Luigi sees the requested task complete and runs nothing, logging no error of its own: the summary's invalid line,
    an ERROR record, explains exit code 1 at every logging level up to ERROR."""
    out = tmp_path / "out"
    _, preprocessing_key = task_keys(load_example("hdf5"))
    (out / "preprocessing" / preprocessing_key).mkdir(parents=True)
    assert run_pipeline(repo_root, out) == 1
    assert task_errors(caplog) == []
    invalid = [record for record in caplog.records if record.name == "pipeline" and " invalid: " in record.getMessage()]
    assert [record.levelno for record in invalid] == [logging.ERROR]
    assert summary(caplog) == ["Reading incomplete:", "Preprocessing invalid:"]
