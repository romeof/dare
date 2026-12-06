"""Parquet reader: the contract columns of a Parquet file, or of a directory of Parquet part files, in batches of
`batch_rows` rows."""

from collections.abc import Generator, Iterable
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from dare.readers.base import require_columns
from dare.readers.columnar import ArrowReader
from dare.readers.registry import register_reader

FILE_SUFFIX = ".parquet"


@register_reader
class ParquetReader(ArrowReader):
    name = "parquet"

    def _find(self) -> Iterable[Path]:
        """The source file, or the `*.parquet` files (matched case-sensitively) of the source directory, read in
        natural name order; subdirectories are not searched."""
        directory = Path(self.source)
        if directory.is_dir():
            return (path for path in directory.glob(f"*{FILE_SUFFIX}", case_sensitive=True) if path.is_file())
        return super()._find()

    def _iter_raw(self) -> Generator[Any, None, None]:
        # One file and one row group at a time, without pre-buffering: reading all row groups in one call coalesces and
        # decodes ahead across them, holding most of the file in memory; and an open file's footer holds the metadata
        # of all its row groups, so one part's footer is held at a time.
        parts = Path(self.source).is_dir()
        for path in self.resolve():
            if parts:
                self._begin_file(path)
            with pq.ParquetFile(path, pre_buffer=False, page_checksum_verification=True) as file:
                require_columns(file.schema_arrow.names, self.columns, self.location)
                for group in range(file.num_row_groups):
                    yield from file.iter_batches(
                        batch_size=self.batch_rows, row_groups=[group], columns=list(self.names)
                    )
