"""JSON Lines reader: one object per line, parsed against the contract's schema, block by block.

JSON Lines has no header: a contract key absent from a row reads as a null (NaN in a nullable column, a located
error otherwise), and keys outside the contract are ignored. A file holding nothing but JSON whitespace (none at all
included) reads as zero rows.
"""

from collections.abc import Generator
from typing import Any

import pyarrow as pa
import pyarrow.json as pajson

from dare.constants import BLOCK_BYTES
from dare.readers.columnar import ArrowReader, BlockOptions, coalesce, rewound
from dare.readers.registry import register_reader

_JSON_WHITESPACE = b" \t\r\n"  # the four whitespace bytes JSON allows


@register_reader
class JsonlReader(ArrowReader):
    name = "jsonl"
    Options = BlockOptions
    options: BlockOptions

    def _iter_raw(self) -> Generator[Any, None, None]:
        path = self._file()
        with self.hold(path, lambda: pa.input_stream(str(path))) as held:
            with rewound(held, path) as stream:
                if _blank(stream):  # zero rows: the library refuses an input without a value
                    return
            read = pajson.ReadOptions(block_size=self.options.block_size)
            parse = pajson.ParseOptions(explicit_schema=self.schema, unexpected_field_behavior="ignore")
            with (
                rewound(held, path) as stream,
                pajson.open_json(stream, read_options=read, parse_options=parse) as reader,
            ):
                yield from coalesce(reader, self.batch_rows)


def _blank(stream: Any) -> bool:
    """Whether the stream holds only JSON whitespace, read block by block up to its first other byte: one block for a
    file of rows."""
    while block := stream.read(BLOCK_BYTES):
        if block.strip(_JSON_WHITESPACE):
            return False
    return True
