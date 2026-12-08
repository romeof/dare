"""The intermediate store between the two tasks: the one module that names its format.

Reading writes its batches here; Preprocessing checks the stored schema and reads the batches back through the
registered reader of the same format. The workflow passes a task directory and never names the files or their format;
the measuring harness and the tests import `DATA_DIR` and `INTERMEDIATE_READER`. The batches are stored as part files
of a bounded number of row groups: a Parquet footer holds the metadata of every row group in its file, and the writer
keeps it until the file closes, so one file would make memory grow with the input.
"""

from collections.abc import Iterable
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from dare.contract import Batch
from dare.errors import ContractError, Location, ReaderError, TargetError, describe_error
from dare.readers import Reader, build_reader
from dare.readers.columnar import arrow_schema
from dare.readers.parquet import FILE_SUFFIX
from dare.schema import Column, DatasetSection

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
    """The reader of the intermediate stored in `directory`."""
    dataset = DatasetSection(reader=INTERMEDIATE_READER, source=str(directory / DATA_DIR), columns=columns)
    return build_reader(dataset, batch_rows)


def _part(directory: Path, index: int) -> Path:
    if index >= 10**PART_DIGITS:
        raise TargetError(f"{directory}: more than {10**PART_DIGITS} part files; store larger batches")
    return directory / f"part-{index:0{PART_DIGITS}d}{FILE_SUFFIX}"


def _describe(field: pa.Field) -> str:
    return f"{field.type} (nullable={field.nullable})"
