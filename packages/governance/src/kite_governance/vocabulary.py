"""The IR namespaces whose words, concepts, code maps and criteria a caller may read: under the baseline everyone in the
tenant reads them all, and a policy forbidding `vocabulary.read` on a `Kite::Namespace` keeps one from whom it names."""

from kite_kernel import RequestContext, component
from kite_semantic import Namespaces, VocabularySight

from .model import NAMESPACE_TYPE
from .ports import ReadScope

VOCABULARY_READ = "vocabulary.read"


@component(uses=(ReadScope,), provides=(VocabularySight,))
class ScopedVocabulary:
    def __init__(self, scope: ReadScope) -> None:
        self._scope = scope

    async def readable(self, ctx: RequestContext) -> Namespaces:
        found = await self._scope.readable(NAMESPACE_TYPE, VOCABULARY_READ, ctx)
        return Namespaces(frozenset(found.ids), found.digest)
