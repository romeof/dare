"""JSON Lines reader: one object per line, parsed against the contract's schema, block by block.

JSON Lines has no header: a contract key absent from a row reads as a null (NaN in a nullable column, a located
error otherwise), and keys outside the contract are ignored.
"""

from collections.abc import Generator
from typing import Any

import pyarrow.json as pajson

from dare.readers.columnar import ArrowReader, BlockOptions, coalesce
from dare.readers.registry import register_reader


@register_reader
class JsonlReader(ArrowReader):
    name = "jsonl"
    Options = BlockOptions
    options: BlockOptions

    def _iter_raw(self) -> Generator[Any, None, None]:
        path = self._file()
        if path.stat().st_size == 0:  # zero rows: the library refuses empty input
            return
        read = pajson.ReadOptions(block_size=self.options.block_size)
        parse = pajson.ParseOptions(explicit_schema=self.schema, unexpected_field_behavior="ignore")
        with pajson.open_json(path, read_options=read, parse_options=parse) as reader:
            yield from coalesce(reader, self.batch_rows)
