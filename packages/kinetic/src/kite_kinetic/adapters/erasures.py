from collections.abc import Collection

from kite_kernel import RequestContext, adapter, component
from kite_privacy import Erasures

from kite_kinetic.ports import ErasureWatch


@component(uses=(), provides=(ErasureWatch,))
@adapter(ErasureWatch, "privacy", vendor="kite")
class ActionErasures:
    def __init__(self, erasures: Erasures) -> None:
        self._erasures = erasures

    async def began(self, ctx: RequestContext) -> int:
        return await self._erasures.began(ctx)

    async def gone(self, ids: Collection[str], ctx: RequestContext) -> bool:
        return bool(await self._erasures.door("kinetic", ids, ctx))

    async def settle(self, began: int, ids: Collection[str], ctx: RequestContext) -> bool:
        return bool(await self._erasures.settle("kinetic", began, ids, ctx))
