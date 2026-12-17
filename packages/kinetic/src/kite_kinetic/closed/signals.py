from collections.abc import Mapping

from kite_kernel import RequestContext, adapter, component

from kite_kinetic.model import SignalReading
from kite_kinetic.ports import CurrentSignals


@component(provides=(CurrentSignals,))
@adapter(CurrentSignals, "closed", vendor="kite")
class NoSignals:
    """Knows no signal, so a guard that reads one does not hold."""

    async def about(self, entity: str, ctx: RequestContext) -> Mapping[str, SignalReading]:
        return {}
