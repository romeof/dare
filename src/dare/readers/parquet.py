"""Parquet reader: the contract columns of a Parquet file, or of a directory of Parquet part files, in batches of
`batch_rows` rows; and the part helpers it shares with dare's reader of its own targets."""

from collections.abc import Generator, Iterable
from functools import partial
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
        """The source file, or the part files of the source directory (`part_files`), read in natural name order."""
        return part_files(self.source)

    def _iter_raw(self) -> Generator[Any, None, None]:
        # One file and one row group at a time: an open file's footer holds the metadata of all its row groups, so one
        # part's footer is held at a time.
        parts = Path(self.source).is_dir()
        for path in self.resolve():
            if parts:
                self._begin_file(path)
            with self.hold(path, partial(open_part, path)) as file:
                require_columns(file.schema_arrow.names, self.columns, self.location)
                for group in range(file.num_row_groups):
                    yield from group_batches(file, group, self.batch_rows, self.names)


def part_files(source: str) -> Iterable[Path]:
    """The `*.parquet` files (matched case-sensitively) of `source` when it is a directory, subdirectories not searched;
    else `source` itself when it is a file; else none."""
    path = Path(source)
    if path.is_dir():
        return (part for part in path.glob(f"*{FILE_SUFFIX}", case_sensitive=True) if part.is_file())
    return (path,) if path.is_file() else ()


def open_part(path: Path) -> pq.ParquetFile:
    """`path` opened for reading one row group at a time, every page's checksum verified, without pre-buffering:
    reading all row groups in one call coalesces and decodes ahead across them, holding most of the file in memory."""
    return pq.ParquetFile(path, pre_buffer=False, page_checksum_verification=True)


def group_batches(
    file: pq.ParquetFile, group: int, batch_rows: int, names: tuple[str, ...]
) -> Generator[Any, None, None]:
    """The record batches of row group `group` of `file`, the columns `names` only, at most `batch_rows` rows each."""
    yield from file.iter_batches(batch_size=batch_rows, row_groups=[group], columns=list(names))
