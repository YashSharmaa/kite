"""After a restore, the numbered tables have to say what their logs in the object store say, and no more. A table that
is ahead holds rows of a history that was taken back; Kite would count them as soon as their numbers are used anew.

Raises when one cannot be put right: then nobody may be served."""

import asyncio
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
from kite_adapters.clock import SystemClock
from kite_graph.ledger import ClaimLedger
from kite_kernel import AdaptersConfig, Config, ConfigError, NotFound, TableRef, build
from kite_kernel.ports import ObjectStore, TableStore


async def agree(blobs: ObjectStore, tables: TableStore) -> list[str]:
    said = list[str]()
    for place in await _folders(blobs, "ledger"):
        done = await ClaimLedger(blobs, tables, SystemClock()).mend(place)
        said.append(
            f"{place}: ledger and claims agree; {done.removed} rows removed, {done.published} entries published"
        )
    for place in await _folders(blobs, "lineage"):
        said.append(await _lineage(place, blobs, tables))
    return said


async def _folders(blobs: ObjectStore, log: str) -> list[str]:
    return sorted({info.key.split("/")[1] async for info in blobs.list(f"{log}/")})


async def _lineage(place: str, blobs: ObjectStore, tables: TableStore) -> str:
    """Every change is kept in the object store, so Kite makes the table again from them when it is not there."""
    edges, last = TableRef(source="kite", namespace=("lineage", place), name="edges"), 0
    numbers = sorted([int(i.key.rpartition("/")[2]) async for i in blobs.list(f"lineage/{place}/changes/")])
    try:
        stream = await tables.scan(edges, columns=["seq"])
        last = max((pc.max(b["seq"]).as_py() or 0 for b in pa.RecordBatchReader.from_stream(stream)), default=0)
    except NotFound:
        return f"lineage of {place}: made again from {len(numbers)} changes"
    if last <= max(numbers, default=0):
        return f"lineage of {place}: {last} of {len(numbers)} changes are in the table"
    if numbers != list(range(1, len(numbers) + 1)):
        raise ConfigError(f"the changes of lineage of {place} have a gap; restore the objects again")
    await _dropped(tables, edges)
    return f"lineage of {place}: the table was ahead and is made again from {len(numbers)} changes"


async def _dropped(tables: Any, ref: TableRef) -> None:
    from kite_adapters.tables.iceberg import _identifier

    await asyncio.to_thread(tables._catalog.drop_table, _identifier(ref))


async def main(config: Config) -> None:
    adapters = config.section(AdaptersConfig)
    blobs = build(ObjectStore, adapters.blob, config=config)
    for said in await agree(blobs, build(TableStore, adapters.tables, config=config)):
        print(f"tables: {said}")
