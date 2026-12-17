"""What the callers of one process share."""

import asyncio
from collections import OrderedDict
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import pyarrow as pa
from kite_kernel import RequestContext, Unavailable, utcnow

_PATIENCE_S = 60.0  # when the caller sets no deadline
_MAX_CHUNKS = 100  # of a table read bit by bit


class Recent[K, V](OrderedDict[K, V]):
    """Only the entries used last."""

    def __init__(self, most: int) -> None:
        super().__init__()
        self._most = most

    def keep(self, key: K, value: V) -> V:
        self[key] = value
        self.move_to_end(key)
        while len(self) > self._most:
            self.popitem(last=False)
        return value


def grown(table: pa.Table, more: pa.Table) -> pa.Table:
    both = pa.concat_tables([table, more])
    return both.combine_chunks() if both.column(0).num_chunks > _MAX_CHUNKS else both


def patience(ctx: RequestContext) -> float:
    """The moment of the event loop at which the caller no longer waits."""
    if ctx.deadline is None:
        return asyncio.get_running_loop().time() + _PATIENCE_S
    left = (ctx.deadline - utcnow()).total_seconds()  # real time: the caller waits in it, whatever the clock says
    return asyncio.get_running_loop().time() + left


@asynccontextmanager
async def held(lock: asyncio.Lock | asyncio.Semaphore, until: float) -> AsyncGenerator[None]:
    try:
        async with asyncio.timeout_at(until):
            await lock.acquire()
    except TimeoutError:
        raise Unavailable("the graph is too busy; try again") from None
    try:
        yield
    finally:
        lock.release()
