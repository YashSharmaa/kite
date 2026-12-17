from collections import Counter
from collections.abc import Collection, Mapping

from kite_identity.sight import Sight
from kite_identity.worth import Stakes
from kite_kernel import RequestContext

from .api import Signals
from .ports import SignalPlane


class SignalStakes(Stakes):
    """Signals that are raised on entities, as far as the caller may know of them."""

    def __init__(self, plane: SignalPlane, sight: Sight) -> None:
        self._plane, self._sight = plane, sight

    async def of(self, entity_ids: Collection[str], ctx: RequestContext) -> Mapping[str, Mapping[str, int]]:
        asked = set(entity_ids)
        raised = [s for s in await self._plane.current(ctx) if not asked.isdisjoint((s.subject, s.object))]
        shown = await (await self._sight.of(ctx)).cut(Signals(signals=tuple(raised)))
        counts = Counter(id for s in (shown.signals if shown else ()) for id in {s.subject, s.object} & asked if id)
        return {id: {"signal": n} for id, n in counts.items()}
