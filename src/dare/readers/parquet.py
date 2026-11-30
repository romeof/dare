"""Parquet reader: the contract columns of a Parquet file, or of a directory of Parquet part files, in batches of
`batch_rows` rows."""

from collections.abc import Generator, Iterable, Iterator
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
        """The source file, or the part files of the source directory, read in name order."""
        directory = Path(self.source)
        return part_files(directory) if directory.is_dir() else super()._find()

    def _iter_raw(self) -> Generator[Any, None, None]:
        # One file and one row group at a time, without pre-buffering: reading all row groups in one call coalesces and
        # decodes ahead across them, holding most of the file in memory; and an open file's footer holds the metadata
        # of all its row groups, so one part's footer is held at a time.
        for path in self.resolve():
            with pq.ParquetFile(path, pre_buffer=False) as file:
                require_columns(file.schema_arrow.names, self.columns, self.location)
                for group in range(file.num_row_groups):
                    yield from file.iter_batches(
                        batch_size=self.batch_rows, row_groups=[group], columns=list(self.names)
                    )


def part_files(directory: Path) -> Iterator[Path]:
    """The `*.parquet` files of a flat directory of part files, in no order; subdirectories are not searched."""
    return (path for path in directory.glob(f"*{FILE_SUFFIX}") if path.is_file())
