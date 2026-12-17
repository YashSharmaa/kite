from collections.abc import Sequence

from kite_kernel import RequestContext, adapter, component
from kite_privacy import SubjectKeys

from kite_kinetic.ports import IntentTags


@component(uses=(SubjectKeys,), provides=(IntentTags,))
@adapter(IntentTags, "privacy", vendor="kite")
class PrivateTags:
    """Under the master key of the privacy layer, which outlives the keys of erased people."""

    def __init__(self, keys: SubjectKeys) -> None:
        self._keys = keys

    async def tags(self, texts: Sequence[str], ctx: RequestContext) -> Sequence[str]:
        return [str(tag) for tag in await self._keys.tags(texts, "kinetic.intent", ctx)]
