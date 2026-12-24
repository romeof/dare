"""Shared by the Arrow-based readers and the intermediate storage: the derived Arrow schema, the one Arrow -> NumPy
conversion, and `rewound`, through which the text readers take their held stream for each pass over a file.
"""

from collections.abc import Generator, Iterable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pyarrow as pa
from numpy.typing import NDArray
from pydantic import Field, StrictInt

from dare.constants import BLOCK_BYTES, MAX_BLOCK_BYTES
from dare.errors import Location, ReaderError
from dare.readers.base import SingleFileReader
from dare.schema import FIXED_WIDTH_DTYPES, Column, Frozen


class BlockOptions(Frozen):
    """Bytes parsed per block by a streaming text reader."""

    block_size: StrictInt = Field(default=BLOCK_BYTES, gt=0, le=MAX_BLOCK_BYTES)


class ArrowReader(SingleFileReader):
    """Base of the readers whose library yields Arrow record batches; a subclass only yields them."""

    LIBRARY_ERRORS = (pa.ArrowException, OSError)
    DTYPES = FIXED_WIDTH_DTYPES

    def __init__(self, source: str, options: Frozen, columns: tuple[Column, ...], batch_rows: int) -> None:
        super().__init__(source, options, columns, batch_rows)
        self.schema = arrow_schema(columns)

    def _to_arrays(self, item: Any, location: Location) -> dict[str, NDArray[Any]]:
        """The contract columns of a record batch, by name and in contract order, as NumPy arrays.

        The stored type must equal the derived one (no cast), and a null in a non-nullable column is refused before
        Arrow would upcast an int column holding nulls to float64. Null-free numeric columns convert without a copy;
        bool columns (bit-packed in Arrow) and float columns holding nulls (which become NaN) are copied.
        """
        spanned = location.spanning(item.num_rows)
        arrays: dict[str, NDArray[Any]] = {}
        for column, field in zip(self.columns, self.schema, strict=True):
            index = item.schema.get_field_index(column.name)
            if index < 0:
                raise ReaderError(spanned.at(column.name), "column absent from the record batch")
            data = item.column(index)
            if data.type != field.type:
                raise ReaderError(spanned.at(column.name), f"stored type {data.type}, expected {field.type}")
            if data.null_count and not column.nullable:
                raise ReaderError(spanned.at(column.name), f"{data.null_count} null value(s) in a non-nullable column")
            zero_copy = data.null_count == 0 and not pa.types.is_boolean(data.type)
            arrays[column.name] = data.to_numpy(zero_copy_only=zero_copy)
        return arrays


def arrow_schema(columns: tuple[Column, ...]) -> pa.Schema:
    """The contract as an Arrow schema, derived from the NumPy dtypes. Every field is nullable (pyarrow's default),
    so no library enforces nullability: `ArrowReader._to_arrays` is the one null check."""
    return pa.schema([pa.field(column.name, pa.from_numpy_dtype(column.numpy_dtype)) for column in columns])


@contextmanager
def rewound(held: Any, path: Path) -> Iterator[Any]:
    """A stream of `path` from its start for one pass over the file, drawn from `held`, pyarrow's input stream of `path`
    that a reader holds. One that can seek gives a view of its own (`get_stream`), read at its own offsets and holding
    no descriptor, so never closed: pyarrow's streaming parsers read ahead on threads of their own, still reading after
    the parser closes, and a rewind of the shared position (`seek(0)`) would let that read move the next pass's start
    (measured: a shifted header or row). One that cannot seek (a compressed file, which pyarrow decompresses as it
    reads) is never read, and a stream of its own serves the pass, closed at its end."""
    if held.seekable():
        yield held.get_stream(0, held.size())
        return
    with pa.input_stream(str(path)) as stream:
        yield stream


def coalesce(batches: Iterable[Any], rows: int) -> Generator[Any, None, None]:
    """Record batches gathered into units of at least `rows` rows (the last one smaller), so a parser's small blocks do
    not each pay the per-unit conversion and validation."""
    pending: list[Any] = []
    held = 0
    for batch in batches:
        pending.append(batch)
        held += batch.num_rows
        if held >= rows:
            yield pa.concat_batches(pending)
            pending, held = [], 0
    if pending:
        yield pa.concat_batches(pending)
