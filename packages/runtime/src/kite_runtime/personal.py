"""What the runtime keeps about people: nothing. Its worker pool holds the health of each worker in memory, until the
next restart or recovery, with the kind and code of an error but never its message (workers.fault), so a crash that
named a record leaves no trace of it in the pool or on /healthz; it announces state changes naming only the worker,
its state and a number; definitions, settings and the per-process secret declarations name nobody."""

from collections.abc import Mapping, Sequence
from typing import Any

from kite_kernel import RequestContext, component
from kite_privacy import Holding, PersonalStore, Proof


@component(provides=(PersonalStore,))
class RuntimeHolds:
    name = "runtime"
    layers = ("runtime",)
    gaps: tuple[str, ...] = ()

    async def find(self, records: Sequence[str], ctx: RequestContext) -> Sequence[Holding]:
        return ()

    async def collect(self, records: Sequence[str], ctx: RequestContext) -> Mapping[str, Any]:
        return {}

    async def erase(self, records: Sequence[str], ctx: RequestContext) -> None:
        return None

    async def prove(self, records: Sequence[str], ctx: RequestContext) -> Sequence[Proof]:
        return ()
