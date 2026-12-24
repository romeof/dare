"""HDF5 reader: one dataset per column under a group, read by name in units aligned to the stored chunks."""

from collections.abc import Generator
from typing import Any

import h5py
from numpy.typing import NDArray

from dare.errors import ReaderError
from dare.readers.base import SingleFileReader, common_length, require_columns
from dare.readers.registry import register_reader
from dare.schema import FIXED_WIDTH_DTYPES, Frozen


class Hdf5Options(Frozen):
    group: str = "/"


@register_reader
class Hdf5Reader(SingleFileReader):
    name = "hdf5"
    Options = Hdf5Options
    LIBRARY_ERRORS = (OSError, KeyError)
    DTYPES = FIXED_WIDTH_DTYPES
    options: Hdf5Options

    def _iter_raw(self) -> Generator[dict[str, NDArray[Any]], None, None]:
        path = self._file()
        # The chunk cache keeps decompressed chunks and their buffers resident, so peak memory would grow with the
        # input; with it off, reads aligned to whole chunks decompress each chunk once.
        with self.hold(path, lambda: h5py.File(path, "r", rdcc_nbytes=0)) as file:
            group = file[self.options.group]
            if not isinstance(group, h5py.Group):
                raise ReaderError(self.location, f"{self.options.group!r} is not a group")
            members = {name: member for name, member in group.items() if isinstance(member, h5py.Dataset)}
            require_columns(members, self.columns, self.location)
            datasets = {name: members[name] for name in self.names}
            rows = common_length({name: data.shape for name, data in datasets.items()}, self.location)
            step = _unit_rows({data.chunks for data in datasets.values()}, self.batch_rows)
            for start in range(0, rows, step):
                yield {name: data[start : start + step] for name, data in datasets.items()}


def _unit_rows(chunks: set[tuple[int, ...] | None], batch_rows: int) -> int:
    """Rows per read: the largest multiple of the datasets' common chunk length not above `batch_rows` (at least one
    chunk), so no chunk is decompressed twice; `batch_rows` when the datasets are contiguous or chunked unequally."""
    (layout,) = chunks if len(chunks) == 1 else {None}
    if layout is None:
        return batch_rows
    return max(batch_rows // layout[0], 1) * layout[0]
