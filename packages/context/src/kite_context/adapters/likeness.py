"""Nearness of meaning, by the embedding model that an installation names. Asked only where [context].likeness is on."""

import asyncio
import math
from collections import OrderedDict
from collections.abc import Sequence

import pyarrow as pa
from kite_kernel import RequestContext, adapter, component
from kite_kernel.ports import Embedder

from kite_context.ports import Likeness

_KEPT = 20_000  # names whose place is kept
_FAR = 0.3  # nearness at which two texts have nothing to do with each other


@component(uses=(Embedder,), provides=(Likeness,), optional=(Embedder,))
@adapter(Likeness, "embedding", vendor="kite")
class EmbeddedLikeness:
    """Sends the task and names of properties to the model, and never a value."""

    def __init__(self, embedder: Embedder) -> None:
        self._embedder, self.name = embedder, f"embedding {embedder.model}"
        self._known: OrderedDict[str, Sequence[float]] = OrderedDict()

    async def near(self, task: str, names: Sequence[str], ctx: RequestContext) -> Sequence[float]:
        texts = list(dict.fromkeys((task, *names)))
        if new := [text for text in texts if text not in self._known]:
            found = await asyncio.to_thread(pa.table, await self._embedder.embed(new, ctx))
            for text, place in zip(new, found.column(0).to_pylist(), strict=True):
                whole = math.hypot(*place) or 1.0
                self._known[text] = [x / whole for x in place]
        asked, places = self._known[task], [self._known[name] for name in names]
        while len(self._known) > _KEPT:
            self._known.popitem(last=False)
        return [max(0.0, (math.sumprod(asked, place) - _FAR) / (1 - _FAR)) for place in places]
