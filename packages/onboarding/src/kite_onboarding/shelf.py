"""What onboarding learned about sources, kept as files of its own: shapes and counts, never a value."""

import hashlib
from collections.abc import Sequence

from kite_kernel import Model, RequestContext, component
from kite_kernel.ports import ObjectStore


@component(uses=(ObjectStore,))
class Shelf:
    def __init__(self, blobs: ObjectStore) -> None:
        self._blobs = blobs

    async def put(self, name: str, content: Model, ctx: RequestContext) -> None:
        await self._blobs.put(self._key(type(content), name, ctx), content.model_dump_json().encode())

    async def get[M: Model](self, kind: type[M], name: str, ctx: RequestContext) -> M | None:
        key = self._key(kind, name, ctx)
        if await self._blobs.head(key) is None:
            return None
        return kind.model_validate_json(await self._blobs.get(key))

    async def stamp(self, kind: type[Model], name: str, ctx: RequestContext) -> str:
        """Another one as soon as the content is, without reading it."""
        found = await self._blobs.head(self._key(kind, name, ctx))
        return found.etag if found else ""

    async def all[M: Model](self, kind: type[M], ctx: RequestContext) -> Sequence[M]:
        prefix = self._key(kind, "", ctx).rpartition("/")[0] + "/"
        return [kind.model_validate_json(await self._blobs.get(found.key)) async for found in self._blobs.list(prefix)]

    @staticmethod
    def _key(kind: type[Model], name: str, ctx: RequestContext) -> str:
        whose, what = (hashlib.sha256(text.encode()).hexdigest()[:32] for text in (ctx.tenant, name))
        return f"onboarding/{whose}/{kind.__name__.lower()}/{what}.json"
