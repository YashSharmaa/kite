from kite_kernel import Principal, RequestContext, adapter, component

from kite_kinetic.model import ProcessMove, Ruling
from kite_kinetic.ports import ProcessGuard


@component(provides=(ProcessGuard,))
@adapter(ProcessGuard, "closed", vendor="kite")
class NoProcessGuard:
    """Refuses every action that names a process."""

    async def check(self, move: ProcessMove, ctx: RequestContext, *, asked_by: Principal) -> Ruling:
        return Ruling(allowed=False, reasons=(f"no process guard is connected for {move.process}",))

    async def commit(
        self, move: ProcessMove, ctx: RequestContext, *, idempotency_key: str, asked_by: Principal
    ) -> Ruling:
        return await self.check(move, ctx, asked_by=asked_by)

    async def undo(self, move: ProcessMove, ctx: RequestContext, *, idempotency_key: str) -> None: ...
