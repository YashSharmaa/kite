"""Which decisions wait on an entity, so that whether two entities are one is worth a person's question."""

from collections.abc import Collection, Mapping

from kite_kernel import RequestContext

from .memory import DecisionMemory


class DecisionStakes:
    """Decisions proposed or in force that concern each entity, where the caller may see that they do."""

    def __init__(self, memory: DecisionMemory) -> None:
        self._memory = memory

    async def of(self, entity_ids: Collection[str], ctx: RequestContext) -> Mapping[str, Mapping[str, int]]:
        return {entity: {"decision": n} for entity, n in (await self._memory.open_about(entity_ids, ctx)).items()}
