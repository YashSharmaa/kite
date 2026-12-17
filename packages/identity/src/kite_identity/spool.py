"""Rows that wait in a file without a name, to be read as often as needed. It is gone with the process."""

import tempfile
from collections.abc import Iterator
from mmap import ACCESS_READ, mmap
from typing import Any

import pyarrow as pa


class Spool:
    def __init__(self, schema: pa.Schema) -> None:
        self.schema, self.count = schema, 0
        self._file = tempfile.TemporaryFile(prefix="kite-identity-")  # noqa: SIM115  closed with its last reader
        self._writer: Any = pa.ipc.new_stream(self._file, schema, options=pa.ipc.IpcWriteOptions(compression="lz4"))

    def add(self, rows: pa.Table) -> None:
        self.count += len(rows)
        self._writer.write_table(rows.cast(self.schema))

    def read(self) -> pa.RecordBatchReader:
        if self._writer:
            self._writer = self._writer.close()
            self._file.flush()
        return pa.ipc.open_stream(pa.BufferReader(pa.py_buffer(mmap(self._file.fileno(), 0, access=ACCESS_READ))))

    def parts(self, size: int = 1_000_000) -> Iterator[pa.Table]:
        held: list[pa.RecordBatch] = []
        for batch in self.read():
            held.append(batch)
            if sum(b.num_rows for b in held) >= size:
                yield pa.Table.from_batches(held, self.schema)
                held = []
        if held:
            yield pa.Table.from_batches(held, self.schema)
