"""Cross-format equivalence (criterion 3, R4): every example reads to the same common representation, values and dtypes,
equal to every other format's and to the dataset regenerated in memory."""

from itertools import combinations
from typing import Any

import generate
import pytest
from helpers import FORMATS, LoadExample, ReadAll, assert_same_arrays
from numpy.typing import NDArray

from dare.readers import build_reader


@pytest.fixture
def examples(load_example: LoadExample, read_all: ReadAll) -> dict[str, dict[str, NDArray[Any]]]:
    read = {}
    for fmt in FORMATS:
        workflow = load_example(fmt)
        read[fmt] = read_all(build_reader(workflow.dataset, workflow.reading.batch_rows))
    return read


def test_every_format_equals_the_regenerated_dataset(examples: dict[str, dict[str, NDArray[Any]]]) -> None:
    expected = generate.dataset()
    for fmt in FORMATS:
        assert_same_arrays(examples[fmt], expected)


def test_every_pair_of_formats_is_equal(examples: dict[str, dict[str, NDArray[Any]]]) -> None:
    for first, second in combinations(FORMATS, 2):
        assert_same_arrays(examples[first], examples[second])
