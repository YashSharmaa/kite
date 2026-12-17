"""What the packs keep about people: nothing. The feeds remember one moment for each signal, taken from the clock and
not from a row, so that it names no record. What they tell goes to the event bus and from there into the log of the
signals. Each event that has a person behind it names that person's record as its `object`, so that the signals layer
finds and forgets it like any other, and takes in nothing new about somebody who was erased. A feed whose table does
not say whom its rows are about is not put into force. Fitted models, questions about units and the numbers of people
that decide how far off an answer is hold no value of any row."""

from collections.abc import Mapping, Sequence
from typing import Any

from kite_kernel import RequestContext, component
from kite_privacy import Holding, PersonalStore, Proof


@component(provides=(PersonalStore,))
class PacksHold:
    name = "packs"
    layers = ("packs",)
    gaps: tuple[str, ...] = ()

    async def find(self, records: Sequence[str], ctx: RequestContext) -> Sequence[Holding]:
        return ()

    async def collect(self, records: Sequence[str], ctx: RequestContext) -> Mapping[str, Any]:
        return {}

    async def erase(self, records: Sequence[str], ctx: RequestContext) -> None:
        return None

    async def prove(self, records: Sequence[str], ctx: RequestContext) -> Sequence[Proof]:
        return ()
