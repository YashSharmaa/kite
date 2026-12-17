from collections.abc import Collection, Mapping

from kite_kernel import RequestContext, adapter, component

from kite_kinetic.ports import ThingNames


@component(provides=(ThingNames,))
@adapter(ThingNames, "closed", vendor="kite")
class NoNames:
    async def called(self, ids: Collection[str], ctx: RequestContext) -> Mapping[str, str]:
        return {}
