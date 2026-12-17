import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager


class Turns:
    """The transactions of the guard in this process. One that asks identity while it is open runs `alone`: others would
    wait for its lock and hold the very connections that the answer needs."""

    def __init__(self) -> None:
        self._door, self._empty, self._inside = asyncio.Lock(), asyncio.Event(), 0
        self._empty.set()

    @asynccontextmanager
    async def turn(self, *, alone: bool = False) -> AsyncGenerator[None]:
        async with self._door:  # first come, first served, so nobody alone waits for ever
            if alone:
                await self._empty.wait()
                yield
                return
            self._inside += 1
            self._empty.clear()
        try:
            yield
        finally:
            self._inside -= 1
            if not self._inside:
                self._empty.set()
