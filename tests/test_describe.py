"""`scripts/describe.py` (criterion 17): the input with its contract, units and streamed row count; the outputs of a
run, and the located error before the run exists."""

from pathlib import Path

import describe
import pytest

import pipeline


def arguments(repo_root: Path, *extra: str) -> list[str]:
    configs = repo_root / "configs"
    return ["--config", str(configs / "workflow.yaml"), "--overlay", str(configs / "formats" / "hdf5.yaml"), *extra]


def test_input_shows_the_contract_with_units_and_the_row_count(
    repo_root: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert describe.main(arguments(repo_root, "--rows", "3")) == 0
    out = capsys.readouterr().out
    for line in (
        "  time_ns       int64    time   required  ns",
        "  sensor_id     int32    key    required  -",
        "  temperature   float32  value  nullable  degC",
        "  pressure      float32  value  nullable  hPa",
        "  humidity      float32  value  nullable  %",
        "First 3 rows:",
    ):
        assert line in out.splitlines()
    assert out.splitlines()[-1] == "Rows: 2000"


def test_outputs_after_a_run(repo_root: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    args = arguments(repo_root, "--set", f"outputs.root={(tmp_path / 'out').as_posix()}")
    with pytest.raises(SystemExit) as caught:
        describe.main([*args, "--outputs"])
    assert caught.value.code == 1
    assert pipeline.main(args) == 0
    capsys.readouterr()
    assert describe.main([*args, "--outputs", "--rows", "2"]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert "  rows_out: 1992" in lines
    assert '  fills: {"pressure": 2}' in lines
    assert lines[-1] == "Rows: 1992"
