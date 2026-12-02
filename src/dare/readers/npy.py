"""NPY directory reader: one `<column>.npy` file per column, read in lockstep.

At open, one header pass checks every file before any data is read: the arrays are 1-D and of one length, and each
file holds the bytes its header declares. Both read modes then read exactly the declared rows. The default reads
sequential chunks, so resident memory stays one batch; `memory_map: true` slices memory-mapped arrays instead.
"""

from collections.abc import Generator, Iterable, Mapping
from contextlib import ExitStack
from pathlib import Path
from typing import Any, BinaryIO, NamedTuple

import numpy as np
import numpy.lib.format
from numpy.typing import NDArray

from dare.errors import Location, ReaderError
from dare.readers.base import MemoryMapOptions, Reader, common_length, require_columns
from dare.readers.registry import register_reader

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
        headers = {name: _read_header(path, self.location.at(name)) for name, path in paths.items()}
        rows = common_length({name: header.shape for name, header in headers.items()}, self.location)
        for name, header in headers.items():
            declared = header.offset + rows * header.dtype.itemsize
            size = paths[name].stat().st_size
            if size < declared:
                raise ReaderError(self.location.at(name), f"file holds {size} bytes; its header declares {declared}")
        if self.options.memory_map:
            yield from self._mapped(paths, rows)
        else:
            yield from self._sequential(paths, headers, rows)

    def _sequential(
        self, paths: Mapping[str, Path], headers: Mapping[str, _Header], rows: int
    ) -> Generator[dict[str, NDArray[Any]], None, None]:
        with ExitStack() as stack:
            handles: dict[str, BinaryIO] = {}
            for name, path in paths.items():
                handles[name] = stack.enter_context(path.open("rb"))
                handles[name].seek(headers[name].offset)
            for start in range(0, rows, self.batch_rows):
                count = min(self.batch_rows, rows - start)
                chunk = {name: np.fromfile(handles[name], dtype=headers[name].dtype, count=count) for name in paths}
                for name, array in chunk.items():
                    if array.size < count:
                        read = start + array.size
                        raise ReaderError(self.location.at(name), f"file ended after {read} of its {rows} rows")
                yield chunk

    def _mapped(self, paths: Mapping[str, Path], rows: int) -> Generator[dict[str, NDArray[Any]], None, None]:
        arrays: dict[str, NDArray[Any]] = {name: np.load(path, mmap_mode="r") for name, path in paths.items()}
        for start in range(0, rows, self.batch_rows):
            stop = start + self.batch_rows
            yield {name: array[start:stop] for name, array in arrays.items()}


def _read_header(path: Path, location: Location) -> _Header:
    with path.open("rb") as file:
        version = numpy.lib.format.read_magic(file)
        if version == (1, 0):
            shape, _, dtype = numpy.lib.format.read_array_header_1_0(file)
        elif version == (2, 0):
            shape, _, dtype = numpy.lib.format.read_array_header_2_0(file)
        else:
            raise ReaderError(location, f"unsupported .npy format version {version}")
        return _Header(shape, dtype, file.tell())
