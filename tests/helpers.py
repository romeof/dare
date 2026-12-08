"""Plain helpers shared by the test modules; the fixtures live in conftest.py."""

import hashlib
import os
import shutil
from collections.abc import Callable
from pathlib import Path
from typing import Any

import generate
import numpy as np
import pytest
from numpy.typing import NDArray

import pipeline
from dare import tasks
from dare.readers import Reader
from dare.schema import Workflow
from dare.storage import DATA_DIR

REPO_ROOT = Path(__file__).resolve().parents[1]
FORMATS = generate.FORMATS

type LoadExample = Callable[..., Workflow]
type ReadAll = Callable[[Reader], dict[str, NDArray[Any]]]
type Register = Callable[[type[Reader]], type[Reader]]


def assert_same_arrays(found: dict[str, NDArray[Any]], expected: dict[str, NDArray[Any]]) -> None:
    """Exact equality, NaN equal to NaN, and equal dtypes, column by column in the same order."""
    assert list(found) == list(expected)
    for name, array in expected.items():
        assert found[name].dtype == array.dtype, name
        assert np.array_equal(found[name], array, equal_nan=array.dtype.kind == "f"), name


def stored_digest(directory: Path) -> str:
    """One digest of the stored intermediate: every part's name and bytes, in name order."""
    digest = hashlib.sha256()
    for part in sorted((directory / DATA_DIR).iterdir()):
        digest.update(part.name.encode())
        digest.update(part.read_bytes())
    return digest.hexdigest()


def run_pipeline(repo_root: Path, out: Path, *extra: str) -> int:
    """`pipeline.main` on the shipped hdf5 example, its outputs under `out`, with the `extra` arguments."""
    configs = repo_root / "configs"
    args = ["--config", str(configs / "workflow.yaml"), "--overlay", str(configs / "formats" / "hdf5.yaml")]
    return pipeline.main([*args, "--set", f"outputs.root={out.as_posix()}", *extra])


def task_keys(workflow: Workflow) -> tuple[str, str]:
    """The Reading and the Preprocessing key of `workflow`'s DAG, as its tasks compute them."""
    root = tasks.root_task(workflow)
    return root.requires().key, root.key


def one_second_later(path: Path) -> None:
    """Move the file's modification time one second later (file systems store times coarser than 1 ns)."""
    stat = path.stat()
    os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns + 10**9))


def another_process_publishes(monkeypatch: pytest.MonkeyPatch, target: Path) -> None:
    """Another process wins the race for `target`: the first `os.replace` onto it finds a complete copy of the output
    already there, then runs. The patch replaces the `os` module's function, so every other call passes through."""
    replace = os.replace
    published: list[Path] = []

    def winner(source: str | Path, destination: str | Path) -> None:
        if Path(destination) == target and not published:
            published.append(target)
            shutil.copytree(source, target)
        replace(source, destination)

    monkeypatch.setattr("dare.atomic.os.replace", winner)
