"""The common representation and the one check that admits data into it.

A `Batch` is an immutable mapping column name -> 1-D NumPy array, every array of one length and read-only, in contract
order; it carries the label of the partition its rows belong to beside the columns, never as one. Readers hand their raw
arrays to `validate_batch` (through `Reader.batches` and `Reader.read_partition`); everything downstream trusts a
`Batch` and allocates new arrays instead of writing into one.
"""

from collections.abc import Iterator, Mapping, Sequence
from typing import Any

import numpy as np
from numpy.typing import NDArray

from dare.constants import FLAT_PARTITION
from dare.errors import ContractError, LocatedError, Location
from dare.schema import Column

type Partition = str  # a partition is known by its label, unique within its source


class Batch(Mapping[str, NDArray[Any]]):
    """Columns of equal length, every array set read-only on entry, holding rows of the partition `partition`."""

    __slots__ = ("_arrays", "_partition")

    def __init__(self, arrays: Mapping[str, NDArray[Any]], partition: Partition = FLAT_PARTITION) -> None:
        self._arrays = dict(arrays)
        self._partition = partition
        for array in self._arrays.values():
            array.flags.writeable = False

    @property
    def rows(self) -> int:
        return len(next(iter(self._arrays.values())))

    @property
    def partition(self) -> Partition:
        return self._partition

    def select(self, index: slice | NDArray[np.bool_]) -> "Batch":
        """The rows picked by a slice (views) or a boolean mask (copies), every column alike, in the same partition."""
        return Batch({name: array[index] for name, array in self._arrays.items()}, self._partition)

    def __getitem__(self, name: str) -> NDArray[Any]:
        return self._arrays[name]

    def __iter__(self) -> Iterator[str]:
        return iter(self._arrays)

    def __len__(self) -> int:
        return len(self._arrays)


def validate_batch(
    raw: Mapping[str, NDArray[Any]],
    columns: tuple[Column, ...],
    location: Location,
    partition: Partition = FLAT_PARTITION,
) -> Batch:
    """`raw` as a `Batch` of `partition` if it holds exactly the contract's columns, in order, 1-D, of equal length and
    declared dtype, with no NaN in a non-nullable float column; otherwise a `ContractError` at `location`."""
    _check_names(tuple(raw), tuple(column.name for column in columns), location)
    for name, array in raw.items():
        if not isinstance(array, np.ndarray):
            raise ContractError(location.at(name), f"expected a NumPy array, got {type(array).__name__}")
    rows = equal_length({name: array.shape for name, array in raw.items()}, location, ContractError)
    spanned = location.spanning(rows)
    for column in columns:
        array = raw[column.name]
        if array.dtype != column.numpy_dtype:
            raise ContractError(spanned.at(column.name), f"dtype {array.dtype}, expected {column.dtype}")
        if column.numpy_dtype.kind == "f" and not column.nullable:
            nan = np.isnan(array)
            if nan.any():
                row = location.first_row + int(np.argmax(nan))
                raise ContractError(spanned.at(column.name), f"NaN at row {row} in a non-nullable column")
    return Batch(raw, partition)


def _check_names(found: tuple[str, ...], expected: tuple[str, ...], location: Location) -> None:
    if found == expected:
        return
    missing = [name for name in expected if name not in found]
    if missing:
        raise ContractError(location.at(missing[0]), f"missing column(s) {missing}")
    extra = [name for name in found if name not in expected]
    if extra:
        raise ContractError(location.at(extra[0]), f"unexpected column(s) {extra}")
    raise ContractError(location, f"columns out of order: {list(found)}, expected {list(expected)}")


def concatenate(parts: Sequence[Batch]) -> Batch:
    """The rows of `parts`, batches of one partition, as one batch of that partition."""
    if len(parts) == 1:
        return parts[0]
    return Batch({name: np.concatenate([part[name] for part in parts]) for name in parts[0]}, parts[0].partition)


def empty_batch(columns: tuple[Column, ...], partition: Partition) -> Batch:
    """A batch of no rows holding the contract's columns in its dtypes, of the partition `partition`."""
    return Batch({column.name: np.empty(0, dtype=column.numpy_dtype) for column in columns}, partition)


def equal_length(shapes: Mapping[str, tuple[int, ...]], location: Location, error: type[LocatedError]) -> int:
    """The one length of 1-D shapes; a shape that is not 1-D, or a length differing from the first column's, raises
    `error` naming the column (`ContractError` for a batch, `ReaderError` for a stored array checked at open)."""
    for name, shape in shapes.items():
        if len(shape) != 1:
            raise error(location.at(name), f"expected a 1-D array, got shape {shape}")
    first, (rows,) = next(iter(shapes.items()))
    for name, (length,) in shapes.items():
        if length != rows:
            raise error(location.at(name), f"length {length} differs from column {first!r}'s {rows}")
    return rows
