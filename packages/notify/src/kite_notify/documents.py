"""The one place where this layer reads the repository, always as one tenant sees it."""

from collections.abc import Sequence
from typing import Any

from kite_kernel import REGISTRY, RequestContext, Resource
from kite_kernel.ports import IRStore
from kite_semantic.index import as_read


async def documents(ir: IRStore, kind: str, tenant: str, *, ref: str | None = None) -> Sequence[Resource[Any]]:
    """Those of the tenant and the shared ones; its own copy stands in for a shared one of the same name."""
    if kind not in REGISTRY.kinds:
        return []
    return await ir.list(kind, ref=ref, tenant=tenant)


async def of(ir: IRStore, kind: str, ctx: RequestContext) -> Sequence[Resource[Any]]:
    return await documents(ir, kind, ctx.tenant)


def key_of(resource: Resource[Any]) -> str:
    """As references name it, without the tenant."""
    return as_read(str(resource.key))
