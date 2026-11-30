"""Shared fixtures: the repository root, the shipped example workflow, reader helpers and global-state guards."""

import logging
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import luigi.configuration
import numpy as np
import pytest
from helpers import REPO_ROOT, LoadExample, ReadAll, Register
from numpy.typing import NDArray

from dare.config import load_workflow
from dare.readers import REGISTRY, Reader, register_reader
from dare.schema import Workflow


@pytest.fixture
def repo_root(monkeypatch: pytest.MonkeyPatch) -> Path:
    """The repository root, made the working directory: the shipped configs use paths relative to it."""
    monkeypatch.chdir(REPO_ROOT)
    return REPO_ROOT


@pytest.fixture
def load_example(repo_root: Path) -> LoadExample:
    """`load_example(fmt, *sets)`: the shipped workflow with the format's shipped overlay and `--set` items."""

    def load(fmt: str, *sets: str) -> Workflow:
        configs = repo_root / "configs"
        return load_workflow(configs / "workflow.yaml", [configs / "formats" / f"{fmt}.yaml"], list(sets))

    return load


@pytest.fixture
def read_all() -> ReadAll:
    """`read_all(reader)`: every batch of the reader, concatenated per column."""

    def read(reader: Reader) -> dict[str, NDArray[Any]]:
        batches = list(reader.batches())
        return {
            column.name: np.concatenate([batch[column.name] for batch in batches])
            if batches
            else np.empty(0, column.numpy_dtype)
            for column in reader.columns
        }

    return read


@pytest.fixture
def register() -> Iterator[Register]:
    """`register(cls)`: register a test-only reader; every reader registered this way is removed at teardown."""
    names: list[str] = []

    def add(cls: type[Reader]) -> type[Reader]:
        register_reader(cls)
        names.append(cls.name)
        return cls

    yield add
    for name in names:
        REGISTRY.pop(name, None)


@pytest.fixture(autouse=True)
def restore_logging() -> Iterator[None]:
    """Entry points configure the root logger; give every test the state it started with."""
    root = logging.getLogger()
    handlers, level = list(root.handlers), root.level
    levels = {name: logging.getLogger(name).level for name in ("luigi", "luigi-interface")}
    yield
    root.handlers[:] = handlers
    root.setLevel(level)
    for name, saved in levels.items():
        logging.getLogger(name).setLevel(saved)


@pytest.fixture(autouse=True, scope="session")
def luigi_logging_off() -> None:
    """Tests that build tasks directly keep Luigi from installing its own handlers, as `pipeline.py` does."""
    luigi.configuration.get_config().set("core", "no_configure_logging", "true")
