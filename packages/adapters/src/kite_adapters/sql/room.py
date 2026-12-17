import asyncio
import functools
import threading
import time
from typing import NamedTuple

import duckdb
from kite_kernel import Unavailable

_LEAST = 1 / 16  # of everything; with less a run would spill more than it computes
_LOOK_S = 0.02


class Share(NamedTuple):
    part: float  # of the memory, the threads and the spill of this process
    number: int


class Room:
    """What all calculations of a process may use together. Each takes half of what is free, so the first ones get much,
    many at once get little, and their sum never passes the whole. Nobody waits while a useful part is left: a result
    may be read by the next calculation, which would otherwise wait for the one that it reads from."""

    def __init__(self) -> None:
        self._taken: dict[int, float] = {}
        self._lock, self._number = threading.Lock(), 0

    def try_take(self) -> Share | None:
        with self._lock:
            part = (1.0 - sum(self._taken.values())) / 2
            if part < _LEAST:
                return None
            self._number += 1
            self._taken[self._number] = part
            return Share(part, self._number)

    async def take(self, seconds: float) -> Share:
        until = time.monotonic() + seconds
        while (share := self.try_take()) is None:
            if time.monotonic() >= until:
                raise Unavailable("too much is calculated at once; try again in a moment", running=len(self._taken))
            await asyncio.sleep(_LOOK_S)
        return share

    def give(self, share: Share) -> None:
        with self._lock:
            self._taken.pop(share.number, None)


ROOM = Room()


@functools.lru_cache(maxsize=64)
def size(text: str) -> int:
    """Bytes of `4GB` or `1.5 GiB`, as DuckDB reads them."""
    with duckdb.connect() as con:  # the default connection belongs to the whole process, and one call at a time
        ((found,),) = con.execute("SELECT parse_formatted_bytes(?)", [text]).fetchall()
    return int(found)
