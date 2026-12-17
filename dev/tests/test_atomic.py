"""All-or-nothing directories (criteria 6 and 7): publishing, removal, temporary-directory cleanup and its failures, the
sweep of what a killed process left, a target another process publishes first, and the retry of a rename refused on
Windows."""

import ctypes
import logging
import os
import shutil
import signal
import subprocess
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import pytest
from helpers import LoadExample, another_process_publishes, run_pipeline, stored_digest, task_keys

from dare import atomic
from dare.atomic import publish_directory, remove_directory, temp_directory, write_json
from dare.errors import TargetError

CHILD_WAIT_S = 30  # the bound on every wait for a child process
CHILD_SLEEP_S = 60  # a child that the test kills sleeps at most this long
POLL_S = 0.05
TARGET_NAME = "key[0]"  # glob characters: a sweep pattern that did not escape the name would miss its siblings
ERROR_ACCESS_DENIED = 5  # OpenProcess's answer for a process another user holds: alive, as every error but 87 is
FAKE_PID = 4242  # any id: the faked calls only compare it, so no process is probed
WINDOWS_ONLY = "the Win32 process check runs on Windows only"
KILLED_BUILD = """
import os
import time
from pathlib import Path

from dare.atomic import publish_directory


def build(directory):
    (directory / "data.parquet").mkdir()
    (directory / "data.parquet" / "part-000000.parquet").write_bytes(b"placeholder")
    marker = Path({marker!r})
    pending = marker.with_name(marker.name + ".tmp")
    pending.write_text(str(os.getpid()))
    os.replace(pending, marker)
    time.sleep({sleep})


publish_directory(Path({target!r}), build)
"""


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


def test_stale_temporary_directory_is_swept(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    """A leftover named with this process's own id: its process runs, so `temp_directory` clears it, not the sweep."""
    caplog.set_level(logging.INFO, logger="dare.atomic")
    target = tmp_path / "key"
    stale = tmp_path / f"key.tmp-{os.getpid()}"
    stale.mkdir()
    (stale / "leftover").write_bytes(b"x")
    publish_directory(target, fill)
    assert siblings(target) == ["key"]
    assert not (target / "leftover").exists()
    assert swept(caplog) == []


def swept(caplog: pytest.LogCaptureFixture) -> list[str]:
    """The sweep's INFO records: one per leftover removed."""
    return [
        record.getMessage()
        for record in caplog.records
        if record.name == "dare.atomic" and record.levelno == logging.INFO
    ]


@contextmanager
def python_child(code: str) -> Iterator[subprocess.Popen[bytes]]:
    """A child interpreter running `code`; on exit it is killed (a no-op once it has ended) and reaped, bounded."""
    child = subprocess.Popen([sys.executable, "-c", code])
    try:
        yield child
    finally:
        child.kill()
        child.wait(timeout=CHILD_WAIT_S)


@pytest.fixture
def sibling_pids() -> Iterator[tuple[int, int]]:
    """The id of a finished child, its `Popen` held to the end of the test so Windows cannot reuse the id, and the id
    of a live sleeping child."""
    with python_child("pass") as finished, python_child(f"import time; time.sleep({CHILD_SLEEP_S})") as live:
        finished.wait(timeout=CHILD_WAIT_S)
        yield finished.pid, live.pid


def leftover(tmp_path: Path, case: str, suffix: str) -> tuple[Path, Path]:
    """A target named `TARGET_NAME` in a folder of its own, and beside it a directory `<target>.tmp-<suffix>` holding a
    file."""
    target = tmp_path / case / TARGET_NAME
    stale = target.with_name(f"{TARGET_NAME}.tmp-{suffix}")
    stale.mkdir(parents=True)
    (stale / "part").write_bytes(b"x")
    return target, stale


def test_a_dead_process_leftover_is_swept_before_a_build_and_a_removal(
    tmp_path: Path, sibling_pids: tuple[int, int], caplog: pytest.LogCaptureFixture
) -> None:
    finished, _ = sibling_pids
    caplog.set_level(logging.INFO, logger="dare.atomic")
    target, stale = leftover(tmp_path, "publish", str(finished))
    assert publish_directory(target, fill) == "built"
    assert siblings(target) == [TARGET_NAME]
    assert swept(caplog) == [f"removed {stale}: left by process {finished}, which no longer runs"]

    caplog.clear()
    target, stale = leftover(tmp_path, "remove", str(finished))
    target.mkdir()
    fill(target)
    remove_directory(target)
    assert list(target.parent.iterdir()) == []
    assert swept(caplog) == [f"removed {stale}: left by process {finished}, which no longer runs"]


def test_every_other_sibling_is_kept(
    tmp_path: Path, sibling_pids: tuple[int, int], caplog: pytest.LogCaptureFixture
) -> None:
    """Kept, each beside its own target: a live process's directory; the suffixes `old`, `0`, a leading zero and
    2147483648 (above the largest id asked about, 2**31 - 1), none a canonical process id; a file named with a dead
    process's id."""
    finished, live = sibling_pids
    caplog.set_level(logging.INFO, logger="dare.atomic")
    kept = []
    for case, suffix in enumerate((str(live), "old", "0", f"0{finished}", "2147483648")):
        target, stale = leftover(tmp_path, str(case), suffix)
        publish_directory(target, fill)
        kept.append(stale)
    target = tmp_path / "file" / TARGET_NAME
    target.parent.mkdir()
    file = target.with_name(f"{TARGET_NAME}.tmp-{finished}")
    file.write_bytes(b"x")
    publish_directory(target, fill)
    assert all(path.exists() for path in [*kept, file])
    assert swept(caplog) == []


def test_a_killed_build_leaves_its_sibling_and_the_next_run_sweeps_it(
    repo_root: Path, load_example: LoadExample, tmp_path: Path
) -> None:
    """A child killed hard while it builds Reading's target leaves no target and exactly its `<key>.tmp-<pid>`; the next
    run sweeps it and stores what an uninterrupted run stores. The child reports its own id: on Windows the venv's
    `python.exe` is a launcher whose `Popen.pid` is not the interpreter's."""
    out = tmp_path / "out"
    reading_key, _ = task_keys(load_example("hdf5"))
    target = out / "reading" / reading_key
    marker = tmp_path / "pid"
    with python_child(KILLED_BUILD.format(marker=str(marker), sleep=CHILD_SLEEP_S, target=str(target))) as child:
        deadline = time.monotonic() + CHILD_WAIT_S
        while not marker.exists():
            assert child.poll() is None, f"the child ended with code {child.returncode} before reporting its id"
            assert time.monotonic() < deadline, f"no id from the child within {CHILD_WAIT_S} s"
            time.sleep(POLL_S)
        pid = int(marker.read_text())
        os.kill(pid, signal.SIGTERM)
        child.wait(timeout=CHILD_WAIT_S)
    assert not target.exists()
    assert [path.name for path in target.parent.iterdir()] == [f"{reading_key}.tmp-{pid}"]
    assert run_pipeline(repo_root, out) == 0
    assert [path.name for path in target.parent.iterdir()] == [reading_key]
    assert run_pipeline(repo_root, tmp_path / "fresh") == 0
    assert stored_digest(target) == stored_digest(tmp_path / "fresh" / "reading" / reading_key)


@pytest.mark.parametrize(("answer", "alive"), [(ProcessLookupError, False), (PermissionError, True), (None, True)])
def test_posix_liveness_reads_the_answer_of_kill(
    answer: type[OSError] | None, alive: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The POSIX branch on any platform, `os.kill` faked: no such process is dead, a refused signal is another user's
    live process, no exception a live one."""

    def kill(target: int, number: int) -> None:
        assert (target, number) == (FAKE_PID, 0)
        if answer is not None:
            raise answer

    with monkeypatch.context() as patch:
        patch.setattr(sys, "platform", "linux")
        patch.setattr("dare.atomic.os.kill", kill)
        found = atomic._process_alive(FAKE_PID)
    assert found is alive


def test_a_failed_exit_code_query_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    """Windows only: a failed `GetExitCodeProcess` raises the `ctypes.WinError`, never a liveness answer."""
    if sys.platform != "win32":
        pytest.skip(WINDOWS_ONLY)
    monkeypatch.setattr(atomic.kernel32, "GetExitCodeProcess", lambda handle, code: 0)
    with pytest.raises(OSError):
        atomic._process_alive(os.getpid())


@pytest.mark.parametrize(("error", "alive"), [(atomic.ERROR_INVALID_PARAMETER, False), (ERROR_ACCESS_DENIED, True)])
def test_a_process_that_cannot_be_opened_is_dead_only_when_no_process_holds_its_id(
    error: int, alive: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Windows only: `OpenProcess` faked to fail with `error`. A Python callable makes no foreign call, so the fake
    sets the last-error copy ctypes reads; a null handle is `None`."""
    if sys.platform != "win32":
        pytest.skip(WINDOWS_ONLY)

    def refuse(access: int, inherit: bool, target: int) -> None:
        assert (access, inherit, target) == (atomic.PROCESS_QUERY_LIMITED_INFORMATION, False, FAKE_PID)
        ctypes.set_last_error(error)

    monkeypatch.setattr(atomic.kernel32, "OpenProcess", refuse)
    assert atomic._process_alive(FAKE_PID) is alive


@pytest.fixture
def sleeps(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """The delays asked of `time.sleep`, recorded instead of waited."""
    recorded: list[float] = []
    monkeypatch.setattr(time, "sleep", recorded.append)
    return recorded


def publish_on(platform: str, monkeypatch: pytest.MonkeyPatch, target: Path) -> str:
    """`publish_directory(target, fill)` with `sys.platform` set to `platform` for that call only, so both branches of
    the retry run on every host. Precondition: no `<target>.tmp-<pid>` sibling exists (a fresh `tmp_path` has none),
    since `_sweep_stale` would check its process on the patched platform's branch: on Linux the Win32 branch raises
    `NameError` (`kernel32` exists only on Windows), and on Windows the POSIX branch's `os.kill(pid, 0)` sends
    `signal.CTRL_C_EVENT`, which is 0 there, instead of probing."""
    with monkeypatch.context() as patch:
        patch.setattr(sys, "platform", platform)
        return publish_directory(target, fill)


def refused(caplog: pytest.LogCaptureFixture) -> list[str]:
    """The publish's WARNING records: one per refused rename that is retried."""
    return [
        record.getMessage()
        for record in caplog.records
        if record.name == "dare.atomic" and record.levelno == logging.WARNING
    ]


def test_a_target_another_process_publishes_meanwhile_is_a_target_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, sleeps: list[float]
) -> None:
    """Never retried, on Windows either: the rename failed because the target exists."""
    target = tmp_path / "key"
    another_process_publishes(monkeypatch, target)
    with pytest.raises(TargetError, match="already exists") as caught:
        publish_on("win32", monkeypatch, target)
    assert isinstance(caught.value.__cause__, OSError)
    assert siblings(target) == ["key"]
    assert sleeps == []


@pytest.mark.parametrize(("platform", "retried"), [("win32", 4), ("linux", 0)])
def test_a_failed_publish_without_a_target_propagates_unchanged(
    platform: str,
    retried: int,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    sleeps: list[float],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Every rename refused: on Windows the last of five attempts raises, elsewhere the only one."""
    target = tmp_path / "key"
    error = PermissionError(13, "a file is held open")

    def refuse(source: Path, destination: Path) -> None:
        raise error

    monkeypatch.setattr("dare.atomic.os.replace", refuse)
    with pytest.raises(PermissionError) as caught:
        publish_on(platform, monkeypatch, target)
    assert caught.value is error
    assert list(tmp_path.iterdir()) == []
    assert sleeps == [0.25] * retried
    assert len(refused(caplog)) == retried


def test_a_refused_publish_is_retried_on_windows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, sleeps: list[float], caplog: pytest.LogCaptureFixture
) -> None:
    """Refused twice, as a scanner holding the fresh directory refuses it, then published by the third attempt."""
    target = tmp_path / "key"
    replace = os.replace
    attempts: list[Path] = []

    def refuse_twice(source: Path, destination: Path) -> None:
        attempts.append(Path(destination))
        if len(attempts) <= 2:
            raise PermissionError(13, "held by a scanner")
        replace(source, destination)

    monkeypatch.setattr("dare.atomic.os.replace", refuse_twice)
    assert publish_on("win32", monkeypatch, target) == "built"
    assert sorted(path.name for path in target.iterdir()) == ["data.bin", "manifest.json"]
    assert siblings(target) == ["key"]
    assert sleeps == [0.25, 0.25]
    assert refused(caplog) == [
        f"{target}: publish refused ([Errno 13] held by a scanner); retry {retry} of 4" for retry in (1, 2)
    ]


@pytest.mark.parametrize(
    ("error", "creates_target"),
    [(PermissionError(13, "access denied"), True), (FileNotFoundError(2, "no such file"), False)],
)
def test_only_a_refusal_without_a_target_is_retried(
    error: OSError,
    creates_target: bool,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    sleeps: list[float],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """On Windows, a refusal while the target exists is the `TargetError` at once, and an error other than a refusal
    propagates at once: neither is retried."""
    target = tmp_path / "key"

    def fail(source: Path, destination: Path) -> None:
        if creates_target:
            target.mkdir()
        raise error

    monkeypatch.setattr("dare.atomic.os.replace", fail)
    with pytest.raises((TargetError, OSError)) as caught:
        publish_on("win32", monkeypatch, target)
    assert isinstance(caught.value, TargetError) is creates_target
    assert (caught.value.__cause__ if creates_target else caught.value) is error
    assert sleeps == []
    assert refused(caplog) == []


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
