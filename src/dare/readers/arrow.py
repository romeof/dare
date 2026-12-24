"""Arrow IPC file reader: the stored record batches, projected to the contract columns at read time."""

from collections.abc import Generator
from typing import Any

import pyarrow as pa

from dare.readers.base import MemoryMapOptions, require_columns
from dare.readers.columnar import ArrowReader
from dare.readers.registry import register_reader


@register_reader
class ArrowIpcReader(ArrowReader):
    name = "arrow"
    Options = MemoryMapOptions
    options: MemoryMapOptions

    def _iter_raw(self) -> Generator[Any, None, None]:
        path = self._file()
        name = str(path)
        with self.hold(
            path, lambda: pa.memory_map(name, "r") if self.options.memory_map else pa.OSFile(name, "rb")
        ) as source:
            schema = pa.ipc.open_file(source).schema
            require_columns(schema.names, self.columns, self.location)
            included = sorted(schema.get_field_index(name) for name in self.names)
            reader = pa.ipc.open_file(source, options=pa.ipc.IpcReadOptions(included_fields=included))
            for index in range(reader.num_record_batches):
                yield reader.get_batch(index)
