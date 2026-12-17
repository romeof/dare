"""`dev/scripts/describe.py` (criterion 17): the input with its contract, units and streamed row count; the outputs of a
run, and the located error before the run exists or for a report that is not a JSON object; `--no-count`, which shows
the head and stops the stream early, reading no stored unit past the head's, whatever the prefetch."""

import logging
from collections.abc import Generator, Iterator
from contextlib import contextmanager
from pathlib import Path

import describe
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from helpers import LoadExample, task_keys

import pipeline
from dare.constants import REPORT_FILE
from dare.contract import Batch
from dare.streaming import stream


def arguments(repo_root: Path, *extra: str, fmt: str = "hdf5") -> list[str]:
    configs = repo_root / "configs"
    return ["--config", str(configs / "workflow.yaml"), "--overlay", str(configs / "formats" / f"{fmt}.yaml"), *extra]


def preprocessing_folder(load_example: LoadExample, out: Path) -> Path:
    """The example's Preprocessing output folder under the outputs root `out`, created empty."""
    _, preprocessing_key = task_keys(load_example("hdf5"))
    folder = out / "preprocessing" / preprocessing_key
    folder.mkdir(parents=True)
    return folder


def late_error_csv(repo_root: Path, load_example: LoadExample, tmp_path: Path) -> tuple[Path, list[str]]:
    """A copy of the example CSV with an unparseable value in its last line, and the arguments that read it in 64 KiB
    blocks and two-row batches, Reading's prefetch at 2 (which only the counting default uses): the file spans two
    blocks, the error lies in the second, and the head is complete before it is read. Every setting is explicit, so no
    default can change what the tests test."""
    source = Path(load_example("csv").dataset.source)
    lines = source.read_text(encoding="utf-8").splitlines()
    fields = lines[-1].split(",")
    fields[2] = "warm"
    lines[-1] = ",".join(fields)
    copy = tmp_path / source.name
    copy.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    settings = (
        f"dataset.source={copy.as_posix()}",
        "dataset.options.block_size=65536",
        "reading.batch_rows=2",
        "reading.prefetch_batches=2",
    )
    return copy, arguments(repo_root, *(item for setting in settings for item in ("--set", setting)), fmt="csv")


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


def test_outputs_folder_without_its_report_is_one_located_line(
    repo_root: Path, load_example: LoadExample, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    out = tmp_path / "out"
    folder = preprocessing_folder(load_example, out)
    with pytest.raises(SystemExit) as caught:
        describe.main(arguments(repo_root, "--set", f"outputs.root={out.as_posix()}", "--outputs"))
    assert caught.value.code == 1
    errors = [record.getMessage() for record in caplog.records if record.levelno >= logging.ERROR]
    assert errors == [f"no report at {folder / REPORT_FILE}: the folder is not a Preprocessing output"]


@pytest.mark.parametrize(
    ("content", "error"),
    [(b"nonsense", "not a JSON file: JSONDecodeError: "), (b"[]", "not a JSON object (got []: list)")],
)
def test_a_corrupt_report_is_one_located_line(
    content: bytes,
    error: str,
    repo_root: Path,
    load_example: LoadExample,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    out = tmp_path / "out"
    report_file = preprocessing_folder(load_example, out) / REPORT_FILE
    report_file.write_bytes(content)
    with pytest.raises(SystemExit) as caught:
        describe.main(arguments(repo_root, "--set", f"outputs.root={out.as_posix()}", "--outputs"))
    assert caught.value.code == 1
    (line,) = (record.getMessage() for record in caplog.records if record.levelno >= logging.ERROR)
    assert line.startswith(f"{report_file}: {error}")


def test_no_count_shows_the_head_and_stops_early(
    repo_root: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The example in two-row batches, Reading's prefetch at 2: the stream runs in the calling thread (prefetch 0), the
    three-row head takes two batches, then the stream stops; without the stop, all 1,000 would be taken."""
    taken: list[int] = []
    depths: list[int] = []

    def recorded(streamed: Iterator[Batch]) -> Iterator[Batch]:
        for batch in streamed:
            taken.append(batch.rows)
            yield batch

    @contextmanager
    def counting(batches: Generator[Batch, None, None], batch_rows: int, prefetch: int) -> Iterator[Iterator[Batch]]:
        depths.append(prefetch)
        with stream(batches, batch_rows, prefetch) as streamed:
            yield recorded(streamed)

    monkeypatch.setattr(describe, "stream", counting)
    settings = ["--set", "reading.batch_rows=2", "--set", "reading.prefetch_batches=2"]
    assert describe.main(arguments(repo_root, "--rows", "3", "--no-count", *settings)) == 0
    lines = capsys.readouterr().out.splitlines()
    assert len(lines[lines.index("First 3 rows:") + 1 :]) == 4  # the header and three rows, last
    assert not any(line.startswith("Rows:") for line in lines)
    assert taken == [2, 2]
    assert depths == [0]


def test_outputs_with_no_count(repo_root: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    args = arguments(repo_root, "--set", f"outputs.root={(tmp_path / 'out').as_posix()}")
    assert pipeline.main(args) == 0
    capsys.readouterr()
    assert describe.main([*args, "--outputs", "--no-count", "--rows", "2"]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert "  rows_out: 1992" in lines
    assert len(lines[lines.index("First 2 rows:") + 1 :]) == 3  # the header and two rows, last
    assert not any(line.startswith("Rows:") for line in lines)


def test_the_default_checks_every_row(
    repo_root: Path, load_example: LoadExample, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Without `--no-count` the whole input is read and checked: the error in the last line fails the inspection."""
    copy, args = late_error_csv(repo_root, load_example, tmp_path)
    with pytest.raises(SystemExit) as caught:
        describe.main([*args, "--rows", "3"])
    assert caught.value.code == 1
    (line,) = (record.getMessage() for record in caplog.records if record.levelno >= logging.ERROR)
    assert line.startswith(f"source={copy.as_posix()} batch=")
    assert "'warm'" in line


def test_no_count_skips_the_rest_of_the_input(
    repo_root: Path,
    load_example: LoadExample,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """With `--no-count` the stream stops after the head: the error in the last line is never read."""
    _, args = late_error_csv(repo_root, load_example, tmp_path)
    assert describe.main([*args, "--rows", "3", "--no-count"]) == 0
    assert "First 3 rows:" in capsys.readouterr().out.splitlines()
    assert [record.getMessage() for record in caplog.records if record.levelno >= logging.ERROR] == []


def test_no_count_never_reads_the_unit_after_the_head(
    repo_root: Path,
    load_example: LoadExample,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The example's first six rows as Parquet in two-row row groups, a null in the non-nullable `sensor_id` of row 2,
    read in two-row batches at Reading's prefetch 2: `--no-count` with a two-row head never reads the second row group,
    which a producer reading ahead would reach before the stop; the counting default fails on it."""
    table = pq.read_table(load_example("parquet").dataset.source).slice(0, 6)
    index = table.schema.get_field_index("sensor_id")
    sensor = table.column(index).to_numpy()
    table = table.set_column(index, "sensor_id", pa.array(sensor, mask=np.arange(sensor.size) == 2))
    copy = tmp_path / "sensors.parquet"
    pq.write_table(table, copy, row_group_size=2)
    settings = (f"dataset.source={copy.as_posix()}", "reading.batch_rows=2", "reading.prefetch_batches=2")
    args = arguments(repo_root, *(item for setting in settings for item in ("--set", setting)), fmt="parquet")
    assert describe.main([*args, "--rows", "2", "--no-count"]) == 0
    assert "First 2 rows:" in capsys.readouterr().out.splitlines()
    assert [record.getMessage() for record in caplog.records if record.levelno >= logging.ERROR] == []
    with pytest.raises(SystemExit) as caught:
        describe.main([*args, "--rows", "2"])
    assert caught.value.code == 1
    (line,) = (record.getMessage() for record in caplog.records if record.levelno >= logging.ERROR)
    assert line == (
        f"source={copy.as_posix()} batch=1 rows=2-3 column=sensor_id: 1 null value(s) in a non-nullable column"
    )
