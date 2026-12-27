"""The intermediate store between the two tasks: the one module that names its format.

Reading writes its batches here, with the index of their partitions (`PartitionIndex`) when there are several;
Preprocessing checks the stored schema and reads the batches back, partition by partition, through dare's reader of its
own targets (`open_intermediate`), which shares the Arrow conversion and the part helpers of the registered reader of
the same format. The workflow passes a task directory and never names the files or their format; the measuring harness
and the tests import `DATA_DIR` and `INTERMEDIATE_READER`. The batches are stored as part files of a bounded number of
row groups: a Parquet footer holds the metadata of every row group in its file, and the writer keeps it until the file
closes, so one file would make memory grow with the input.
"""

from collections.abc import Generator, Iterable, Sequence
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from dare.atomic import read_json_object, write_json
from dare.constants import FLAT_PARTITION, INDEX_FILE, INDEX_LABEL, INDEX_PARTITIONS, INDEX_ROWS
from dare.contract import Batch, Partition
from dare.errors import ContractError, Location, ReaderError, TargetError, describe_error
from dare.provenance import manifest_path, read_manifest
from dare.readers.base import NoOptions, PartitionedReader, Reader, require_columns
from dare.readers.columnar import ArrowReader, arrow_schema
from dare.readers.parquet import FILE_SUFFIX, group_batches, open_part, part_files
from dare.schema import Column

DATA_DIR = "data.parquet"
INTERMEDIATE_READER = "parquet"
COMPRESSION = "zstd"
INTEGER_ENCODING = "DELTA_BINARY_PACKED"  # no dictionary: encoding near-unique values cost most of the write (measured)
FLOAT_ENCODING = "BYTE_STREAM_SPLIT"
PART_ROW_GROUPS = 256  # bounds the row-group metadata a writer keeps until the file closes (docs/performance.md)
PART_DIGITS = 6  # zero-padded part numbers sort in write order below 10**PART_DIGITS parts
CHECK_BATCH_ROWS = 1  # the schema check's reader only resolves the parts; it reads no row


def write_intermediate(batches: Iterable[Batch], directory: Path, columns: tuple[Column, ...]) -> int:
    """Write `batches` into `directory` as part files (`write_parts`), one row group per non-empty batch, and return
    the rows written."""
    schema = arrow_schema(columns)
    records = (pa.record_batch([batch[column.name] for column in columns], schema=schema) for batch in batches)
    return write_parts(records, directory / DATA_DIR, schema)


def write_parts(batches: Iterable[pa.RecordBatch], directory: Path, schema: pa.Schema) -> int:
    """Create `directory` and write `batches` into it, one row group per non-empty batch, in part files of at most
    `PART_ROW_GROUPS` row groups whose names sort in write order; return the rows written.

    Part 0 is written even when no batch arrives, so the schema is always stored. Each part is closed before any
    failure cleanup runs, so Windows can remove the directory.
    """
    directory.mkdir()
    pending = (batch for batch in batches if batch.num_rows)
    batch = next(pending, None)
    rows = 0
    index = 0
    while True:
        with open_writer(_part(directory, index), schema) as writer:
            groups = 0
            while batch is not None and groups < PART_ROW_GROUPS:
                writer.write_batch(batch, row_group_size=batch.num_rows)
                rows += batch.num_rows
                groups += 1
                batch = next(pending, None)
        if batch is None:
            return rows
        index += 1


def open_writer(path: Path, schema: pa.Schema) -> pq.ParquetWriter:
    """A Parquet writer with the intermediate's settings: zstd, no dictionary, integer columns delta-packed and float
    columns byte-stream-split (any other column stays plain), and a CRC per page (incompressible pages are stored raw:
    only a checksum detects their damage)."""
    return pq.ParquetWriter(
        path,
        schema,
        compression=COMPRESSION,
        use_dictionary=False,
        column_encoding={
            field.name: INTEGER_ENCODING if pa.types.is_integer(field.type) else FLOAT_ENCODING
            for field in schema
            if pa.types.is_integer(field.type) or pa.types.is_floating(field.type)
        },
        write_page_checksum=True,
    )


class PartitionIndex:
    """The rows of each listed partition, counted as the batches pass to the writer, and the index file that records
    them."""

    def __init__(self, labels: Sequence[Partition]) -> None:
        self._rows = dict.fromkeys(labels, 0)

    def count(self, batches: Iterable[Batch]) -> Generator[Batch, None, None]:
        """`batches` passed through, each one's rows added to its partition. A partition not listed, or one arriving
        after a partition listed later, is a `TargetError`: the index records contiguous partitions in listing order."""
        positions = {label: position for position, label in enumerate(self._rows)}
        reached = 0
        for batch in batches:
            position = positions.get(batch.partition)
            if position is None:
                raise TargetError(f"partition {batch.partition!r} arrived, which the source did not list")
            if position < reached:
                raise TargetError(f"partition {batch.partition!r} arrived after a partition listed later")
            reached = position
            self._rows[batch.partition] += batch.rows
            yield batch

    def write(self, directory: Path) -> None:
        """`index.json` in `directory` when more than one partition is listed: every label in listing order with its
        rows, a partition without rows included. A target of one partition keeps the layout it had before partitions
        existed."""
        if len(self._rows) > 1:
            entries = [{INDEX_LABEL: label, INDEX_ROWS: rows} for label, rows in self._rows.items()]
            write_json(directory / INDEX_FILE, {INDEX_PARTITIONS: entries})


def check_schema(directory: Path, columns: tuple[Column, ...]) -> None:
    """Every part the intermediate's reader resolves in `directory` stores exactly the contract's schema: metadata
    reads, one footer at a time, before any row. No part is that reader's located `ReaderError`; a footer the library
    cannot read is a `ReaderError` naming its part."""
    expected = arrow_schema(columns)
    reader = open_intermediate(directory, columns, CHECK_BATCH_ROWS)
    for path in reader.resolve():
        location = Location(str(path), 0, 0)
        try:
            found = pq.read_schema(path)
        except reader.LIBRARY_ERRORS as exc:
            raise ReaderError(location, describe_error(exc)) from exc
        if found.equals(expected):
            continue
        if found.names != expected.names:
            raise ContractError(location, f"stored columns {found.names}, expected {expected.names}")
        for stored, field in zip(found, expected, strict=True):
            if not stored.equals(field):
                raise ContractError(location.at(field.name), f"stored {_describe(stored)}, expected {_describe(field)}")


def open_intermediate(directory: Path, columns: tuple[Column, ...], batch_rows: int) -> Reader:
    """The reader of the intermediate stored in `directory`, partition by partition (`_TargetReader`)."""
    return _TargetReader(directory, columns, batch_rows)


class _TargetReader(PartitionedReader, ArrowReader):
    """dare's reader of its own target: the intermediate in `<target>/data.parquet`, a part directory or one file, read
    as the registered reader of its format reads it (`ArrowReader`'s conversion, the part helpers), one partition at a
    time. Its labels are the target's index's, else the one its manifest records, or none for a target of no partition,
    else the flat partition of a directory without a manifest. Not registered: a configuration names a format, this
    reads a layout.
    """

    ACCEPTS_EMPTY_LISTING = True

    def __init__(self, target: Path, columns: tuple[Column, ...], batch_rows: int) -> None:
        super().__init__(str(target / DATA_DIR), NoOptions(), columns, batch_rows)
        self._target = target

    def _find(self) -> Iterable[Path]:
        return part_files(self.source)

    def _partitions(self) -> tuple[Partition, ...]:
        """The index's labels; without an index, the one label the manifest records, or none (several are a
        `TargetError`, as is none beside recorded rows: a manifest that lost its labels), or the flat partition when the
        target has no manifest either."""
        index = self._index()
        if index is not None:
            return tuple(index)
        manifest = manifest_path(self._target)
        if not manifest.is_file():
            return (FLAT_PARTITION,)
        recorded = read_manifest(self._target)
        if len(recorded.partitions) > 1:
            raise TargetError(f"{manifest}: {len(recorded.partitions)} partitions but no {INDEX_FILE} beside it")
        if not recorded.partitions and recorded.rows_out:
            raise TargetError(f"{manifest}: no partition but {recorded.rows_out} rows")
        return tuple(recorded.partitions)

    def _iter_partition(self, label: Partition) -> Generator[Any, None, None]:
        """The record batches of the partition `label`: its rows in the index (the whole store without an index), read
        by whole row groups, skipped by their footer row counts until the first, part by part as the registered reader
        reads them. An empty range yields nothing wherever it sits; a boundary inside a row group, or a non-empty range
        ending beyond the stored rows, is a `ContractError` naming the part."""
        index = self._index()
        stop: int | None = None
        if index is None:
            first = 0
        elif label in index:
            first, stop = index[label].start, index[label].stop
        else:
            raise TargetError(f"{self._target / INDEX_FILE}: no partition {label!r}")
        if first == stop:
            return
        parts = Path(self.source).is_dir()
        position = 0
        for path in self.resolve():
            if parts:
                self._begin_file(path)
            with open_part(path) as file:
                require_columns(file.schema_arrow.names, self.columns, self.location)
                for group in range(file.num_row_groups):
                    end = position + file.metadata.row_group(group).num_rows
                    if end <= first:
                        position = end
                        continue
                    if position < first or (stop is not None and end > stop):
                        raise ContractError(
                            self.location, f"partition {label!r}, rows [{first}, {stop}), splits row group {group}"
                        )
                    yield from group_batches(file, group, self.batch_rows, self.names)
                    if end == stop:
                        return
                    position = end
        if stop is not None:
            raise ContractError(
                self.location, f"partition {label!r}, rows [{first}, {stop}), ends beyond the {position} stored rows"
            )

    def _index(self) -> dict[Partition, range] | None:
        """Each partition's rows in the target's index, in its order, or None for a target without an index.

        The index must be exactly `{"partitions": [{"label": <string>, "rows": <int >= 0>}, ...]}`, its labels in order
        the manifest's `partitions`, each listed once, and its rows summing to the manifest's `rows_out`, the rows the
        target stores;
        anything else is a `TargetError` naming it, and an index beside no manifest is `read_manifest`'s. A split moved
        along row-group edges that keeps the labels and the total passes: the manifest records no rows per partition.
        """
        path = self._target / INDEX_FILE
        if not path.is_file():
            return None
        data = read_json_object(path)
        manifest = read_manifest(self._target)
        entries = data.get(INDEX_PARTITIONS)
        if set(data) != {INDEX_PARTITIONS} or not isinstance(entries, list) or not all(map(_is_entry, entries)):
            raise TargetError(
                f'{path}: not a partition index: expected {{"{INDEX_PARTITIONS}": [{{"{INDEX_LABEL}": <string>, '
                f'"{INDEX_ROWS}": <int >= 0>}}, ...]}}'
            )
        labels = [entry[INDEX_LABEL] for entry in entries]
        if labels != manifest.partitions:
            raise TargetError(f"{path}: partitions {labels} differ from the manifest's {manifest.partitions}")
        repeated = sorted({label for label in labels if labels.count(label) > 1})
        if repeated:
            raise TargetError(f"{path}: partition(s) {repeated} listed more than once")
        ranges: dict[Partition, range] = {}
        first = 0
        for entry in entries:
            ranges[entry[INDEX_LABEL]] = range(first, first + entry[INDEX_ROWS])
            first += entry[INDEX_ROWS]
        if first != manifest.rows_out:
            raise TargetError(f"{path}: {first} rows, but the manifest records {manifest.rows_out}")
        return ranges


def _part(directory: Path, index: int) -> Path:
    if index >= 10**PART_DIGITS:
        raise TargetError(f"{directory}: more than {10**PART_DIGITS} part files; store larger batches")
    return directory / f"part-{index:0{PART_DIGITS}d}{FILE_SUFFIX}"


def _describe(field: pa.Field) -> str:
    return f"{field.type} (nullable={field.nullable})"


def _is_entry(entry: object) -> bool:
    """`entry` is one index entry: exactly a string label and a row count that is an int, not a bool, never negative."""
    return (
        isinstance(entry, dict)
        and set(entry) == {INDEX_LABEL, INDEX_ROWS}
        and isinstance(entry[INDEX_LABEL], str)
        and type(entry[INDEX_ROWS]) is int
        and entry[INDEX_ROWS] >= 0
    )
