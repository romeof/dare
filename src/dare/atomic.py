"""All-or-nothing directories: every task target is built under a temporary sibling and published by one `os.replace`.

An exception leaves neither the target nor the temporary directory; a killed process leaves `<target>.tmp-<pid>`, which
the next build or removal of that target removes once no process with that id runs; a leftover that cannot be removed
fails that build with the OS error naming it. A cleanup failure is logged and attached to the original exception, which
is re-raised unchanged. On Windows, a rename refused while the target does not exist is retried a few times within
about a second, since a scanner may hold a fresh directory briefly.

It also writes a build's JSON files inside the unpublished build directory (`write_json`) and reads one back as a JSON
object, a file that is not one being a `TargetError` naming it (`read_json_object`).
"""

import glob
import json
import logging
import os
import reprlib
import shutil
import sys
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from dare.constants import TEMP_SUFFIX
from dare.errors import TargetError, describe_error

logger = logging.getLogger(__name__)

REPLACE_TRIES = 5  # Windows only: a scanner may hold a fresh directory briefly; about one second of retries in all
REPLACE_RETRY_S = 0.25
MAX_PID = 2**31 - 1  # the largest id asked about: POSIX's os.kill takes a C int, and ctypes masks a DWORD silently
PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
ERROR_INVALID_PARAMETER = 87  # OpenProcess's answer for an id that no process holds
STILL_ACTIVE = 259  # the exit code GetExitCodeProcess reports for a running process

if sys.platform == "win32":
    import ctypes
    from ctypes import wintypes

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    kernel32.OpenProcess.restype = wintypes.HANDLE
    kernel32.GetExitCodeProcess.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
    kernel32.GetExitCodeProcess.restype = wintypes.BOOL
    kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
    kernel32.CloseHandle.restype = wintypes.BOOL


def publish_directory[T](target: Path, build: Callable[[Path], T]) -> T:
    """Build `target` in a temporary sibling with `build(temp)`, then publish it in one step; return what `build`
    returned. The siblings killed processes left are swept first (`_sweep_stale`). An existing target is a
    `TargetError`, also when another process publishes it meanwhile: a directory cannot be replaced in one step on
    every platform. On Windows, a rename refused with `PermissionError` while the target does not exist is retried,
    `REPLACE_TRIES` attempts `REPLACE_RETRY_S` apart, each retry logged at WARNING; the last refusal, like every other
    failure without a target, propagates unchanged."""
    _sweep_stale(target)
    with temp_directory(_temp_sibling(target)) as temp:
        result = build(temp)
        if target.exists():
            raise _exists_error(target)
        tries = REPLACE_TRIES if sys.platform == "win32" else 1
        for attempt in range(1, tries + 1):
            try:
                os.replace(temp, target)
                break
            except OSError as exc:
                if target.exists():
                    raise _exists_error(target) from exc
                if attempt == tries or not isinstance(exc, PermissionError):
                    raise
                logger.warning("%s: publish refused (%s); retry %d of %d", target, exc, attempt, tries - 1)
                time.sleep(REPLACE_RETRY_S)
    return result


def remove_directory(target: Path) -> None:
    """Remove `target` all or nothing: sweep the siblings killed processes left (`_sweep_stale`), move the target aside
    in one step, then delete the moved copy.

    A failed move (a file held open) leaves the target whole; a failed deletion leaves only the temporary sibling, never
    a partial target, which would count as complete since a target is complete when its directory exists.
    """
    _sweep_stale(target)
    aside = _temp_sibling(target)
    _clear(aside)
    os.replace(target, aside)
    shutil.rmtree(aside)


def _sweep_stale(target: Path) -> None:
    """Remove every directory `<target>.tmp-<pid>` whose suffix is a canonical process id (decimal, no leading zero,
    1 to `MAX_PID`: the only names `_temp_sibling` writes) and whose process no longer runs; log each at INFO, since
    it may hold a whole intermediate. Every other sibling is kept: a file, another suffix, a live process's directory
    (this process's own included, which `temp_directory` clears)."""
    prefix_chars = len(target.name + TEMP_SUFFIX)
    for path in sorted(target.parent.glob(glob.escape(target.name) + TEMP_SUFFIX + "*")):
        suffix = path.name[prefix_chars:]
        pid = int(suffix) if suffix.isdecimal() else 0
        if str(pid) != suffix or not 1 <= pid <= MAX_PID or not path.is_dir() or _process_alive(pid):
            continue
        shutil.rmtree(path)
        logger.info("removed %s: left by process %d, which no longer runs", path, pid)


def _process_alive(pid: int) -> bool:
    """Whether a process with id `pid` runs. On Windows, an id no process holds is dead; any other refusal to open the
    process, access denied included, counts as alive; an open process is alive while its exit code is `STILL_ACTIVE`,
    so a process that exited with code 259 reads as alive, and its leftover waits for a run in which that id is free.
    Elsewhere, `os.kill(pid, 0)` answers by exception only: no such process is dead, a refused signal means another
    user's live process, no exception a live one; any other `OSError` propagates."""
    if sys.platform == "win32":
        handle = kernel32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, pid)
        if not handle:
            return ctypes.get_last_error() != ERROR_INVALID_PARAMETER
        try:
            code = wintypes.DWORD()
            if not kernel32.GetExitCodeProcess(handle, ctypes.byref(code)):
                raise ctypes.WinError(ctypes.get_last_error())
            return code.value == STILL_ACTIVE
        finally:
            kernel32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


@contextmanager
def temp_directory(path: Path) -> Iterator[Path]:
    """A fresh directory at `path` (a stale one left there by an earlier process is cleared first; at a target's
    temporary sibling, that process had this process's id), removed when the body raises; on a clean exit, whatever
    the body left there is removed too."""
    _clear(path)
    path.mkdir(parents=True)
    try:
        yield path
    except BaseException as exc:
        _discard(path, exc)
        raise
    _clear(path)


def write_json(path: Path, value: object) -> None:
    """`value` as sorted, indented UTF-8 JSON with a trailing newline. Written directly: callers write only inside a
    build directory that `publish_directory` has not yet published."""
    path.write_text(json.dumps(value, sort_keys=True, indent=2) + "\n", encoding="utf-8", newline="\n")


def read_json_object(path: Path) -> dict[str, Any]:
    """The JSON object in `path`; a file that is not UTF-8 JSON, or whose JSON is not an object, is a `TargetError`
    naming the file."""
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except ValueError as exc:  # JSONDecodeError and UnicodeDecodeError are both ValueErrors
        raise TargetError(f"{path}: not a JSON file: {describe_error(exc)}") from exc
    if not isinstance(data, dict):
        raise TargetError(f"{path}: not a JSON object (got {reprlib.repr(data)}: {type(data).__name__})")
    return data


def _temp_sibling(target: Path) -> Path:
    return target.with_name(f"{target.name}{TEMP_SUFFIX}{os.getpid()}")


def _exists_error(target: Path) -> TargetError:
    return TargetError(f"{target} already exists")


def _clear(path: Path) -> None:
    if path.exists():
        shutil.rmtree(path)


def _discard(path: Path, original: BaseException) -> None:
    """Remove `path` after `original` was raised; each removal failure is logged and attached to `original`."""

    def note(function: Callable[..., object], failed: str, error: BaseException) -> None:
        logger.error("cannot remove %s: %r", failed, error)
        original.add_note(f"cleanup could not remove {failed}: {error!r}")

    if path.exists():
        shutil.rmtree(path, onexc=note)
