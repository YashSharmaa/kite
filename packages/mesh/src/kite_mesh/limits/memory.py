"""Rate limits in this process: behind a load balancer each copy paces on its own, so a sender may make up to as many
times the rate as there are copies."""

import time
from collections.abc import Callable

from kite_kernel import Config, adapter

from kite_mesh.ports import RateLimiter
from kite_mesh.public import Pacer, PublicConfig


@adapter(RateLimiter, "memory", vendor="kite")
class MemoryRateLimiter:
    def __init__(self, config: Config, *, clock: Callable[[], float] = time.monotonic) -> None:
        self.pacer = Pacer(config.section(PublicConfig), clock)

    async def take(self, sender: str, path: str) -> float:
        return self.pacer.take((sender, path))

    async def close(self) -> None:
        return None
