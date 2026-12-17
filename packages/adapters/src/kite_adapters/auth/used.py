"""Single-use credentials for one copy of Kite. Several copies share the PostgreSQL adapter ([adapters] state)."""

from datetime import datetime

from kite_kernel import Unavailable, adapter, component
from kite_kernel.ports import Clock, UsedCredentials

MAX_HELD = 1_000_000  # ids held until they expire; past that a sign-in is refused, never an old id forgotten


@component(uses=(Clock,), provides=(UsedCredentials,))
@adapter(UsedCredentials, "memory", vendor="kite")
class MemoryUsedCredentials:
    def __init__(self, clock: Clock) -> None:
        self.clock = clock
        self._until: dict[tuple[str, str], datetime] = {}

    async def seen(self, tenant: str, assertion_id: str, until: datetime) -> bool:
        now, key = self.clock.now(), (tenant, assertion_id)
        if (held := self._until.get(key)) is not None and held > now:
            return True
        if len(self._until) >= MAX_HELD:
            for k in [k for k, t in self._until.items() if t <= now]:
                del self._until[k]
            if len(self._until) >= MAX_HELD:  # dropping a live id would let it be replayed
                raise Unavailable("too many sign-ins are still within their validity; try again shortly")
        self._until[key] = until
        return False
