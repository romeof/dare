"""All-or-nothing directories (criteria 6 and 7): publishing, removal, temporary-directory cleanup and its failures."""

import logging
import os
import shutil
from pathlib import Path

import pytest

from dare.atomic import publish_directory, remove_directory, temp_directory, write_json
from dare.errors import TargetError


class BuildFailure(Exception):
    pass


def siblings(target: Path) -> list[str]:
    return sorted(path.name for path in target.parent.iterdir())


def fill(directory: Path) -> str:
    (directory / "data.bin").write_bytes(b"rows")
    write_json(directory / "manifest.json", {"rows": 2})
    return "built"


def test_success_publishes_the_directory_and_returns_the_build_result(tmp_path: Path) -> None:
    target = tmp_path / "task" / "key"
    assert publish_directory(target, fill) == "built"
    assert sorted(path.name for path in target.iterdir()) == ["data.bin", "manifest.json"]
    assert siblings(target) == ["key"]
    assert (target / "manifest.json").read_bytes() == b'{\n  "rows": 2\n}\n'


def test_failure_leaves_no_target_and_no_temporary_directory(tmp_path: Path) -> None:
    target = tmp_path / "key"
    error = BuildFailure("half written")

    def build(directory: Path) -> None:
        fill(directory)
        raise error

    with pytest.raises(BuildFailure) as caught:
        publish_directory(target, build)
    assert caught.value is error
    assert list(tmp_path.iterdir()) == []


def test_existing_target_is_refused(tmp_path: Path) -> None:
    target = tmp_path / "key"
    target.mkdir()
    with pytest.raises(TargetError, match="already exists"):
        publish_directory(target, fill)
    assert siblings(target) == ["key"]


def test_stale_temporary_directory_is_swept(tmp_path: Path) -> None:
    target = tmp_path / "key"
    stale = tmp_path / f"key.tmp-{os.getpid()}"
    stale.mkdir()
    (stale / "leftover").write_bytes(b"x")
    publish_directory(target, fill)
    assert siblings(target) == ["key"]
    assert not (target / "leftover").exists()


def test_cleanup_failure_keeps_the_original_exception_with_a_note(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    target = tmp_path / "key"
    error = BuildFailure("half written")
    unlink = os.unlink

    def held(path: str | Path, *args: object, **kwargs: object) -> None:
        if Path(path).name == "data.bin":
            raise PermissionError(13, "The process cannot access the file", str(path))
        unlink(path)

    def build(directory: Path) -> None:
        fill(directory)
        monkeypatch.setattr(os, "unlink", held)
        raise error

    with pytest.raises(BuildFailure) as caught:
        publish_directory(target, build)
    monkeypatch.undo()
    assert caught.value is error
    assert any("cleanup could not remove" in note and "data.bin" in note for note in error.__notes__)
    assert any(record.levelno == logging.ERROR and "cannot remove" in record.message for record in caplog.records)
    assert not target.exists()


def test_temp_directory_clean_exit_removes_what_the_body_left(tmp_path: Path) -> None:
    with temp_directory(tmp_path / "scratch") as scratch:
        (scratch / "moved.bin").write_bytes(b"x")
        (scratch / "left.bin").write_bytes(b"y")
        os.replace(scratch / "moved.bin", tmp_path / "moved.bin")
    assert sorted(path.name for path in tmp_path.iterdir()) == ["moved.bin"]


def make_target(tmp_path: Path) -> Path:
    target = tmp_path / "key"
    target.mkdir()
    fill(target)
    return target


def test_remove_directory_leaves_neither_target_nor_temporary(tmp_path: Path) -> None:
    remove_directory(make_target(tmp_path))
    assert list(tmp_path.iterdir()) == []


def test_failed_move_leaves_the_target_whole(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    target = make_target(tmp_path)
    error = PermissionError(13, "a file is held open")

    def refuse(source: Path, destination: Path) -> None:
        raise error

    monkeypatch.setattr("dare.atomic.os.replace", refuse)
    with pytest.raises(PermissionError) as caught:
        remove_directory(target)
    assert caught.value is error
    assert sorted(path.name for path in target.iterdir()) == ["data.bin", "manifest.json"]


def test_failed_deletion_leaves_only_the_temporary_sibling(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    target = make_target(tmp_path)
    error = PermissionError(13, "a file is held open")

    def refuse(path: Path) -> None:
        raise error

    monkeypatch.setattr("dare.atomic.shutil.rmtree", refuse)
    with pytest.raises(PermissionError) as caught:
        remove_directory(target)
    monkeypatch.undo()
    assert caught.value is error
    assert siblings(target) == [f"key.tmp-{os.getpid()}"]
    shutil.rmtree(tmp_path / f"key.tmp-{os.getpid()}")
