from kite_kernel import ApprovalRequired, Capability, Container, Denied, RequestContext, adapter, component
from pydantic import BaseModel

from kite_kinetic.ports import PolicyPreview


@component(provides=(PolicyPreview,))
@adapter(PolicyPreview, "closed", vendor="kite")
class AskedPreview:
    """Whoever stands around every call is asked as for a call."""

    def __init__(self, container: Container) -> None:
        self._container = container

    async def allows(self, capability: Capability, payload: BaseModel, ctx: RequestContext) -> bool:
        try:
            await self._container.invoke(capability, payload, ctx)
        except Denied, ApprovalRequired:
            return False
        return True
