import hashlib
from collections.abc import Sequence

from kite_kernel import RequestContext, adapter, component

from kite_kinetic.ports import IntentTags


@component(provides=(IntentTags,))
@adapter(IntentTags, "closed", vendor="kite")
class PlainTags:
    """Digests that anybody can check a guess against."""

    async def tags(self, texts: Sequence[str], ctx: RequestContext) -> Sequence[str]:
        return [hashlib.sha256(text.encode()).hexdigest() for text in texts]
