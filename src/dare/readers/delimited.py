"""CSV reader: a header row, then rows parsed straight into the contract's types, block by block."""

from collections.abc import Generator
from typing import Any

import pyarrow.csv as pacsv

from dare.readers.base import require_columns
from dare.readers.columnar import ArrowReader, BlockOptions, coalesce
from dare.readers.registry import register_reader


@register_reader
class CsvReader(ArrowReader):
    name = "csv"
    Options = BlockOptions
    options: BlockOptions

    def _iter_raw(self) -> Generator[Any, None, None]:
        path = self._file()
        read = pacsv.ReadOptions(block_size=self.options.block_size)
        # The header names come from the parser itself, so a BOM, quoting, or an empty or binary file behaves alike in
        # both passes and fails as a library error.
        with pacsv.open_csv(path, read_options=read) as header:
            names = header.schema.names
        require_columns(names, self.columns, self.location)
        convert = pacsv.ConvertOptions(column_types=self.schema, include_columns=list(self.names))
        with pacsv.open_csv(path, read_options=read, convert_options=convert) as reader:
            yield from coalesce(reader, self.batch_rows)
