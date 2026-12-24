"""ROOT reader: the branches of a TTree, read through uproot's plain local-file source without an array cache."""

import zlib
from collections.abc import Generator
from typing import Any

import uproot
from numpy.typing import NDArray

from dare.errors import ReaderError
from dare.readers.base import SingleFileReader, require_columns
from dare.readers.registry import register_reader
from dare.schema import FIXED_WIDTH_DTYPES, Frozen


class RootOptions(Frozen):
    tree: str


@register_reader
class RootReader(SingleFileReader):
    name = "root"
    Options = RootOptions
    # Observed on truncated, foreign and corrupted files: short reads (OSError), a foreign file (ValueError), corrupt
    # baskets (zlib.error, DeserializationError), and a missing tree (KeyInFileError).
    LIBRARY_ERRORS = (
        OSError,
        ValueError,
        zlib.error,
        uproot.KeyInFileError,
        uproot.deserialization.DeserializationError,
    )
    DTYPES = FIXED_WIDTH_DTYPES
    options: RootOptions

    def _iter_raw(self) -> Generator[dict[str, NDArray[Any]], None, None]:
        # uproot's default local source and its array cache would keep file pages and decoded arrays resident, so
        # peak memory would grow with the input: read through the plain file source, without a cache.
        path = self._file()
        source = uproot.source.file.MultithreadedFileSource
        with self.hold(path, lambda: uproot.open(path, handler=source, array_cache=None)) as file:
            tree = file[self.options.tree]
            if not isinstance(tree, uproot.TTree):
                raise ReaderError(self.location, f"{self.options.tree!r} is not a tree")
            require_columns(tree.keys(), self.columns, self.location)
            for chunk in tree.iterate(filter_name=list(self.names), step_size=self.batch_rows, library="np"):
                yield {name: chunk[name] for name in self.names}
