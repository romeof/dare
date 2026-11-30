"""Plain helpers shared by the test modules; the fixtures live in conftest.py."""

from collections.abc import Callable
from pathlib import Path
from typing import Any

import numpy as np
from numpy.typing import NDArray

from dare.readers import Reader
from dare.schema import Workflow

REPO_ROOT = Path(__file__).resolve().parents[1]
FORMATS = ("hdf5", "root", "parquet", "arrow", "csv", "jsonl", "npy")

type LoadExample = Callable[..., Workflow]
type ReadAll = Callable[[Reader], dict[str, NDArray[Any]]]
type Register = Callable[[type[Reader]], type[Reader]]


def assert_same_arrays(found: dict[str, NDArray[Any]], expected: dict[str, NDArray[Any]]) -> None:
    """Exact equality, NaN equal to NaN, and equal dtypes, column by column in the same order."""
    assert list(found) == list(expected)
    for name, array in expected.items():
        assert found[name].dtype == array.dtype, name
        assert np.array_equal(found[name], array, equal_nan=array.dtype.kind == "f"), name
