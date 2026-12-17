from kite_governance import CallRights
from kite_governance.interceptor import Governance
from kite_governance.mode import Mode
from kite_kernel import Capability, RequestContext, adapter, component
from pydantic import BaseModel

from kite_kinetic.ports import PolicyPreview


@component(uses=(CallRights,), provides=(PolicyPreview,))
@adapter(PolicyPreview, "governance", vendor="kite")
class GovernancePreview:
    """Decided as the enforcement point would decide it, and not recorded, as nobody has done anything."""

    def __init__(self, governance: Governance, mode: Mode) -> None:
        self._governance, self._mode = governance, mode

    async def allows(self, capability: Capability, payload: BaseModel, ctx: RequestContext) -> bool:
        if capability.name not in await self._governance.callable([capability.name], ctx):
            return False
        return self._mode.observing() or (await self._governance.decide(capability, payload, ctx))[0] == "allow"
