"""The committed example data (D8, R8): its checksums, regeneration by value, no machine path inside it, and the
generator's all-or-nothing writes."""

import hashlib
import logging
import os
import sys
from pathlib import Path
from typing import Any

import generate
import pyarrow.parquet as pq
import pytest
from helpers import FORMATS, LoadExample, ReadAll, assert_same_arrays

from dare import storage
from dare.readers import build_reader

EXAMPLE = Path("data/example")
MIN_PATH_CHARS = 6  # the shortest machine path searched for in the example files


def sums(directory: Path) -> dict[str, str]:
    lines = (directory / generate.SUMS_FILE).read_text(encoding="utf-8").splitlines()
    return {name: digest for digest, name in (line.split("  ", 1) for line in lines)}


def test_committed_files_match_their_checksums(repo_root: Path) -> None:
    listed = sums(repo_root / EXAMPLE)
    files = sorted(p for p in (repo_root / EXAMPLE).rglob("*") if p.is_file() and p.name != generate.SUMS_FILE)
    assert sorted(listed) == sorted(p.relative_to(repo_root / EXAMPLE).as_posix() for p in files)
    for name, digest in listed.items():
        assert hashlib.sha256((repo_root / EXAMPLE / name).read_bytes()).hexdigest() == digest, name


def test_checksum_lines_use_posix_paths(repo_root: Path) -> None:
    names = list(sums(repo_root / EXAMPLE))
    assert "sensors_npy/time_ns.npy" in names
    assert not any("\\" in name for name in names)


def test_committed_example_stays_small(repo_root: Path) -> None:
    assert sum(p.stat().st_size for p in (repo_root / EXAMPLE).rglob("*") if p.is_file()) < 1_000_000


@pytest.mark.parametrize("fmt", FORMATS)
def test_regeneration_equals_the_committed_values(
    fmt: str, load_example: LoadExample, read_all: ReadAll, tmp_path: Path, regenerated: Path
) -> None:
    workflow = load_example(fmt)
    committed = read_all(build_reader(workflow.dataset, workflow.reading.batch_rows))
    source = regenerated / Path(workflow.dataset.source).name
    dataset = workflow.dataset.model_copy(update={"source": str(source)})
    assert_same_arrays(read_all(build_reader(dataset, workflow.reading.batch_rows)), committed)


@pytest.fixture(scope="module")
def regenerated(tmp_path_factory: pytest.TempPathFactory) -> Path:
    out = tmp_path_factory.mktemp("regenerated")
    assert generate.main(["--out", str(out)]) == 0
    return out


def test_no_committed_file_holds_a_machine_path(repo_root: Path) -> None:
    """A local guard on the generating machine: the bytes of the working and home directories, in both separator forms,
    appear in no committed example file (case-insensitive on Windows). A path too short to search is skipped."""
    needles = path_needles([str(Path.cwd()), str(Path.home())])
    for file in (p for p in (repo_root / EXAMPLE).rglob("*") if p.is_file()):
        data = file.read_bytes().lower() if sys.platform == "win32" else file.read_bytes()
        assert not any(needle in data for needle in needles), file


def test_paths_too_short_to_search_are_skipped() -> None:
    """A short home directory such as `/root` (a Linux root user, a container) or `C:\\a` is no failure of the guard."""
    assert path_needles(["/root", "C:\\a"]) == set()
    assert path_needles(["/root", "/home/user"]) == {b"/home/user", b"\\home\\user"}


def path_needles(paths: list[str]) -> set[bytes]:
    """The bytes to search for: each path in both separator forms, lowercased on Windows; a path shorter than
    `MIN_PATH_CHARS` is skipped, since a few bytes may occur in a binary file by chance."""
    return {
        (form.lower() if sys.platform == "win32" else form).encode()
        for path in paths
        if len(path) >= MIN_PATH_CHARS
        for form in (path, path.replace("\\", "/"), path.replace("/", "\\"))
    }


def test_formats_subset_removes_the_checksums(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    """A run that writes no `SHA256SUMS` removes an existing one, which would no longer describe the folder."""
    caplog.set_level(logging.INFO, logger="generate")
    generate.generate(tmp_path, 1, generate.FORMATS)
    generate.generate(tmp_path, 1, ["csv", "npy"])
    assert sorted(path.name for path in tmp_path.iterdir()) == sorted(generate.FILES.values())
    assert [record.getMessage() for record in caplog.records if record.name == "generate"] == [
        "removed SHA256SUMS: only a full scale-1 run writes it anew, last"
    ]


class MoveFailure(Exception):
    pass


def test_the_checksums_go_before_the_first_move(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (tmp_path / generate.SUMS_FILE).write_text("stale\n", encoding="utf-8")

    def refuse(source: Path, target: Path) -> None:
        raise MoveFailure(target)

    monkeypatch.setattr(generate, "_move", refuse)
    with pytest.raises(MoveFailure):
        generate.generate(tmp_path, 1, ["csv"])
    assert list(tmp_path.iterdir()) == []


def test_files_are_moved_into_place_one_by_one(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A second full run, under another seed, failing at its second move: the first file is renewed, every other file
    is as before, and no checksum file describes the mix."""
    generate.generate(tmp_path, 1, generate.FORMATS)
    before = files(tmp_path)
    move = generate._move
    targets: list[Path] = []

    def second_fails(source: Path, target: Path) -> None:
        targets.append(target)
        if len(targets) == 2:
            raise MoveFailure(target)
        move(source, target)

    monkeypatch.setattr(generate, "_move", second_fails)
    with pytest.raises(MoveFailure):
        generate.generate(tmp_path, 1, generate.FORMATS, seed=generate.SEED + 1)
    after = files(tmp_path)
    first = generate.FILES[generate.FORMATS[0]]
    assert sorted(after) == sorted(name for name in before if name != generate.SUMS_FILE)
    assert after[first] != before[first]
    assert {name: data for name, data in after.items() if name != first} == {
        name: data for name, data in before.items() if name not in (first, generate.SUMS_FILE)
    }


def files(directory: Path) -> dict[str, bytes]:
    """Every file under `directory`, by its POSIX path relative to it, with its bytes."""
    return {
        path.relative_to(directory).as_posix(): path.read_bytes() for path in directory.rglob("*") if path.is_file()
    }


def test_large_parquet_output_is_a_directory_of_part_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, load_example: LoadExample, read_all: ReadAll
) -> None:
    """More chunks than one part file holds: part files under the output's name, read back as the dataset. A later run
    at another scale replaces the directory with a file, and the file with a directory."""
    monkeypatch.setattr(storage, "PART_ROW_GROUPS", 2)
    scale = 2 * generate.CHUNK_BLOCKS + 1  # three chunks: two part files
    path = tmp_path / generate.FILES["parquet"]
    generate.generate(tmp_path, scale, ["parquet"])
    assert [pq.ParquetFile(part).num_row_groups for part in sorted(path.iterdir())] == [2, 1]
    workflow = load_example("parquet")
    dataset = workflow.dataset.model_copy(update={"source": str(path)})
    assert_same_arrays(read_all(build_reader(dataset, workflow.reading.batch_rows)), generate.dataset(scale))
    generate.generate(tmp_path, 1, ["parquet"])
    assert path.is_file()
    generate.generate(tmp_path, scale, ["parquet"])
    assert path.is_dir()
    assert sorted(item.name for item in tmp_path.iterdir()) == [generate.FILES["parquet"]]


class WriteFailure(Exception):
    pass


def test_writer_failing_mid_run_leaves_no_final_file_and_no_temp(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    error = WriteFailure("disk full")
    write_csv = generate.WRITERS["csv"]

    def failing(path: Path, *args: Any) -> None:
        write_csv(path, *args)
        raise error

    monkeypatch.setitem(generate.WRITERS, "csv", failing)
    out = tmp_path / "out"
    with pytest.raises(WriteFailure) as caught:
        generate.generate(out, 1, generate.FORMATS)
    assert caught.value is error
    assert os.listdir(out) == []
