from collections.abc import Collection, Mapping

from kite_identity.sight import Sight
from kite_identity.worth import Stakes
from kite_kernel import Config, NotFound, RequestContext

from .beliefs import Beliefs
from .model import GraphConfig
from .rows import words


class KnownFacts(Stakes):
    """What the graph knows of entities beyond how to reach them. Of the records that point to one, such as claims and
    visits, a few are looked at: that there are some is what matters, and the number says at least how many."""

    def __init__(self, beliefs: Beliefs, sight: Sight, config: Config) -> None:
        self._beliefs, self._sight = beliefs, sight
        self._contact = frozenset(config.section(GraphConfig).contact_words)

    async def of(self, entity_ids: Collection[str], ctx: RequestContext) -> Mapping[str, Mapping[str, int]]:
        try:
            known = await self._beliefs.known_of(entity_ids, await self._sight.of(ctx), ctx)
        except NotFound:  # an empty graph
            return {}
        counts: dict[str, dict[str, int]] = {}
        for entity, predicate, n in known:
            if not self._contact.intersection(words(predicate)):
                told = counts.setdefault(entity, {"fact": 0})
                told["fact"] += n
        return counts
