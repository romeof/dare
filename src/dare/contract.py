"""The common representation, the one check that admits data into it and the conversions a source's text and
date-times take on the way in and out.

A `Batch` is an immutable mapping column name -> 1-D NumPy array, every array of one length and read-only, in contract
order; it carries the label of the partition its rows belong to beside the columns, never as one. Readers hand their raw
arrays to `validate_batch` (through `Reader.batches` and `Reader.read_partition`); everything downstream trusts a
`Batch` and allocates new arrays instead of writing into one.

A reader converts its date-times with `datetime_counts` and its text with `strings`, a consumer turns the counts back
with `datetimes`; each refuses what a bare cast would change silently.
"""

import math
import re
from collections.abc import Iterator, Mapping, Sequence
from typing import Any

import numpy as np
from numpy.typing import NDArray

from dare.constants import FLAT_PARTITION
from dare.errors import ContractError, LocatedError, Location, ReaderError, describe_error
from dare.schema import NUMPY_DTYPES, Column, Dtype

type Partition = str  # a partition is known by its label, unique within its source

_NULLABLE_TEXT = np.dtypes.StringDType(na_object=None)  # a missing entry cast to it reads None, whatever its sentinel
# NumPy's codes of an epoch unit, after an optional multiple (`10ms`) short enough for the C int that holds it. Matched
# before NumPy reads the unit, since NumPy also takes `generic`, which is no unit, turns a divisor into another unit
# (`s/2`) and divides by a zero divisor or multiple (`m/0`, `0s`), which ends the interpreter.
_EPOCH_UNIT = re.compile(r"(?:[1-9][0-9]{0,8})?(?:[YMWDhms]|[mu\u03bcnpfa]s)")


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


def datetime_counts(values: NDArray[Any], column: Column, location: Location) -> NDArray[np.int64]:
    """A reader's date-times as the contract carries them: int64 counts of `column`'s unit from the epoch, NaT the int64
    minimum. An array that is no `datetime64` of that unit is a `ReaderError` at the column, never rescaled, as is a
    masked entry, naming its row: re-batching drops a mask and leaves the value under it."""
    dtype = _datetime_dtype(column)
    if values.dtype == dtype and not np.ma.is_masked(values):
        return values.astype(np.int64)
    located = location.spanning(len(values)).at(column.name)
    if values.dtype != dtype:
        raise ReaderError(located, f"dtype {values.dtype}, expected {dtype}")
    row = location.first_row + int(np.argmax(np.ma.getmaskarray(values)))
    raise ReaderError(located, f"masked value at row {row}: a missing date-time is NaT")


def strings(values: NDArray[Any], column: Column, location: Location) -> NDArray[Any]:
    """A reader's text in the contract's dtype, NumPy's variable-width strings; an array already of it is returned as
    is. The contract has no nullable text: a missing value, whatever marks it, is a `ReaderError` at the column naming
    its row, as is an item that is no `str` or that NumPy cannot store, a lone surrogate, say, and an array of another
    kind is refused by its dtype."""
    text = NUMPY_DTYPES[Dtype.STRING]
    masked = np.ma.is_masked(values)
    if values.dtype == text and not masked:
        return values
    located = location.spanning(len(values)).at(column.name)
    kind = values.dtype.kind
    if kind not in ("O", "T", "U"):
        raise ReaderError(located, f"dtype {values.dtype}, expected text")
    missing = "missing value at row {}: the contract has no nullable text"
    if masked:  # read from the mask alone: re-batching would drop it and leave the text under it, garbage perhaps
        raise ReaderError(located, missing.format(location.first_row + int(np.argmax(np.ma.getmaskarray(values)))))
    # Beside a mask, only an object array and a string dtype with a sentinel can hold a missing value or an item that is
    # no text. They are read item by item before the cast, which would write either as text ('None', '5').
    if kind == "O" or hasattr(values.dtype, "na_object"):
        items = values if kind == "O" else values.astype(_NULLABLE_TEXT)
        for row, item in enumerate(items.tolist(), location.first_row):
            if isinstance(item, str):
                continue
            if item is None or (isinstance(item, float) and math.isnan(item)):
                raise ReaderError(located, missing.format(row))
            raise ReaderError(located, f"row {row} holds a {type(item).__name__}, not text")
    try:
        return values.astype(text)
    except (TypeError, UnicodeEncodeError) as exc:  # of fixed-width text and of an object array: neither names the row
        row = location.first_row + next(row for row in range(len(values)) if not _casts(values[row : row + 1], text))
        raise ReaderError(located, f"row {row} holds text NumPy cannot store: {describe_error(exc)}") from exc


def _casts(values: NDArray[Any], dtype: np.dtype[Any]) -> bool:
    """Whether NumPy casts the text `values` to `dtype`: the exception of a refused cast is the answer."""
    try:
        values.astype(dtype)
    except (TypeError, UnicodeEncodeError):
        return False
    return True


def datetimes(counts: NDArray[Any], column: Column) -> NDArray[np.datetime64]:
    """A batch's int64 counts as a consumer's date-times, `datetime64` of `column`'s unit, the int64 minimum back to
    NaT. Counts of another dtype are a `ValueError`: a cast from float would truncate them."""
    dtype = _datetime_dtype(column)
    if counts.dtype != np.int64:
        raise ValueError(f"column {column.name!r} holds {counts.dtype}, expected the int64 counts of a date-time")
    return counts.astype(dtype)


def _datetime_dtype(column: Column) -> np.dtype[np.datetime64]:
    """The `datetime64` of `column`'s unit; a column without one, or whose unit is no epoch code (`_EPOCH_UNIT`), is a
    `ValueError`. A code is taken at its word: a unit `m` meant as metres reads as minutes."""
    if column.unit is None:
        raise ValueError(f"column {column.name!r} has no unit: a date-time column names its epoch unit")
    if not _EPOCH_UNIT.fullmatch(column.unit):
        raise ValueError(
            f"column {column.name!r} has unit {column.unit!r}, not the epoch unit a date-time column names"
        )
    return np.dtype(f"datetime64[{column.unit}]")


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
