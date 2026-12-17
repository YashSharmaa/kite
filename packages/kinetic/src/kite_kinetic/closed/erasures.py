from collections.abc import Collection

from kite_kernel import RequestContext, adapter, component

from kite_kinetic.ports import ErasureWatch


@component(provides=(ErasureWatch,))
@adapter(ErasureWatch, "closed", vendor="kite")
class NobodyErased:
    """Without the privacy layer nobody is ever erased."""

    async def began(self, ctx: RequestContext) -> int:
        return 0

    async def gone(self, ids: Collection[str], ctx: RequestContext) -> bool:
        return False

    async def settle(self, began: int, ids: Collection[str], ctx: RequestContext) -> bool:
        return False
