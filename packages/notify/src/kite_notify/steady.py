import asyncio
import math
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager


@asynccontextmanager
async def steady(seconds: float) -> AsyncGenerator[None]:
    """An answer, or a refusal, comes at the end of a full interval, so that how long it took says nothing."""
    loop = asyncio.get_running_loop()
    began = loop.time()
    try:
        yield
    finally:
        if seconds:
            await asyncio.sleep(math.ceil((loop.time() - began) / seconds) * seconds - (loop.time() - began))
