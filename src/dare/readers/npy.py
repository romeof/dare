"""NPY directory reader: one `<column>.npy` file per column, read in lockstep.

At open, one header pass checks every file before any data is read: the arrays are 1-D and of one length, of a dtype
holding no Python objects, and each file holds the bytes its header declares. Both read modes then read exactly the
declared rows, through the handle the header pass read, so each column file opens once per read. The default reads
sequential chunks, so resident memory stays one batch; `memory_map: true` slices memory-mapped arrays instead.
"""

from collections.abc import Generator, Iterable, Mapping
from contextlib import ExitStack
from functools import partial
from pathlib import Path
from typing import Any, BinaryIO, NamedTuple

import numpy as np
import numpy.lib.format
from numpy.typing import NDArray

from dare.errors import Location, ReaderError
from dare.readers.base import MemoryMapOptions, Reader, common_length, require_columns
from dare.readers.registry import register_reader
from dare.schema import FIXED_WIDTH_DTYPES

FILE_SUFFIX = ".npy"


class _Header(NamedTuple):
    shape: tuple[int, ...]
    dtype: np.dtype[Any]
    offset: int


@register_reader
class NpyReader(Reader):
    name = "npy"
    Options = MemoryMapOptions
    LIBRARY_ERRORS = (OSError, ValueError)
    DTYPES = FIXED_WIDTH_DTYPES
    options: MemoryMapOptions

    def _find(self) -> Iterable[Path]:
        """The contract columns' files in the source directory (`<column>.npy`, the suffix matched case-sensitively);
        any other file is neither read nor listed."""
        directory = Path(self.source)
        wanted = set(self.names)
        found = directory.glob(f"*{FILE_SUFFIX}", case_sensitive=True) if directory.is_dir() else ()
        return (path for path in found if path.stem in wanted and path.is_file())

    def _iter_raw(self) -> Generator[dict[str, NDArray[Any]], None, None]:
        files = {path.stem: path for path in self.resolve()}
        require_columns(files, self.columns, self.location)
        paths = {name: files[name] for name in self.names}
        # One stack spans the header pass and the data pass, so a one-pass session closes no column between them.
        with ExitStack() as stack:
            handles: dict[str, BinaryIO] = {
                name: stack.enter_context(self.hold(path, partial(_open, path))) for name, path in paths.items()
            }
            headers = {name: _read_header(handle, self.location.at(name)) for name, handle in handles.items()}
            rows = common_length({name: header.shape for name, header in headers.items()}, self.location)
            for name, header in headers.items():
                declared = header.offset + rows * header.dtype.itemsize
                size = paths[name].stat().st_size
                if size < declared:
                    raise ReaderError(
                        self.location.at(name), f"file holds {size} bytes; its header declares {declared}"
                    )
            if self.options.memory_map:
                yield from self._mapped(handles, headers, rows)
            else:
                yield from self._sequential(handles, headers, rows)

    def _sequential(
        self, handles: Mapping[str, BinaryIO], headers: Mapping[str, _Header], rows: int
    ) -> Generator[dict[str, NDArray[Any]], None, None]:
        for name, handle in handles.items():
            handle.seek(headers[name].offset)
        for start in range(0, rows, self.batch_rows):
            count = min(self.batch_rows, rows - start)
            chunk = {name: np.fromfile(handles[name], dtype=headers[name].dtype, count=count) for name in handles}
            for name, array in chunk.items():
                if array.size < count:
                    read = start + array.size
                    raise ReaderError(self.location.at(name), f"file ended after {read} of its {rows} rows")
            yield chunk

    def _mapped(
        self, handles: Mapping[str, BinaryIO], headers: Mapping[str, _Header], rows: int
    ) -> Generator[dict[str, NDArray[Any]], None, None]:
        # A map made from a file object keeps its own reference to the file: it and its views stay readable after the
        # handle is closed (measured).
        arrays: dict[str, NDArray[Any]] = {
            name: np.memmap(handle, headers[name].dtype, "r", headers[name].offset, headers[name].shape)
            for name, handle in handles.items()
        }
        for start in range(0, rows, self.batch_rows):
            stop = start + self.batch_rows
            yield {name: array[start:stop] for name, array in arrays.items()}


def _open(path: Path) -> BinaryIO:
    return path.open("rb")


def _read_header(file: BinaryIO, location: Location) -> _Header:
    """The header of the held column file, read from its start; a dtype holding Python objects is refused here, since a
    memory map made from a file object maps one without an error (measured)."""
    file.seek(0)
    version = numpy.lib.format.read_magic(file)
    if version == (1, 0):
        shape, _, dtype = numpy.lib.format.read_array_header_1_0(file)
    elif version == (2, 0):
        shape, _, dtype = numpy.lib.format.read_array_header_2_0(file)
    else:
        raise ReaderError(location, f"unsupported .npy format version {version}")
    if dtype.hasobject:
        raise ReaderError(location, f"dtype {dtype} holds Python objects")
    return _Header(shape, dtype, file.tell())
