"""All-or-nothing directories: every task target is built under a temporary sibling and published by one `os.replace`.

A failed build leaves neither the target nor the temporary directory; a cleanup failure is logged and attached to the
original exception, which is re-raised unchanged.
"""

import json
import logging
import os
import shutil
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path

from dare.constants import TEMP_SUFFIX
from dare.errors import TargetError

logger = logging.getLogger(__name__)


def publish_directory[T](target: Path, build: Callable[[Path], T]) -> T:
    """Build `target` in a temporary sibling with `build(temp)`, then publish it in one step; return what `build`
    returned. An existing target is a `TargetError`: a directory cannot be replaced in one step on every platform."""
    with temp_directory(_temp_sibling(target)) as temp:
        result = build(temp)
        if target.exists():
            raise TargetError(f"{target} already exists")
        os.replace(temp, target)
    return result


def remove_directory(target: Path) -> None:
    """Remove `target` all or nothing: move it aside in one step, then delete the moved copy.

    A failed move (a file held open) leaves the target whole; a failed deletion leaves only the temporary sibling, never
    a partial target, which would count as complete since a target is complete when its directory exists.
    """
    aside = _temp_sibling(target)
    _clear(aside)
    os.replace(target, aside)
    shutil.rmtree(aside)


@contextmanager
def temp_directory(path: Path) -> Iterator[Path]:
    """A fresh directory at `path` (a stale one from a crashed run is cleared first), removed when the body raises;
    on a clean exit, whatever the body left there is removed too."""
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


def _temp_sibling(target: Path) -> Path:
    return target.with_name(f"{target.name}{TEMP_SUFFIX}{os.getpid()}")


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
