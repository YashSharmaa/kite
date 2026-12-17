"""Whose rights a duty is done with."""

from kite_fabric import Federation
from kite_kernel import KiteError, Principal, RequestContext, TableRef

OFFICER, _ASKED = "kite.privacy", "asked_by"


def on_duty(ctx: RequestContext, purpose: str = "legal") -> RequestContext:
    """What the law asks for is done with the rights of Kite itself, and not of whoever pressed the button: else what
    they may not read would be left out. What they get to see is cut afterwards. Records of the work name them."""
    who = Principal(id=OFFICER, kind="service", attrs={_ASKED: asker(ctx)})
    return ctx.model_copy(update={"principal": who, "purpose": purpose, "scopes": ()})


def asker(ctx: RequestContext) -> str:
    who = ctx.principal
    return str(who.attrs.get(_ASKED, who.id)) if who.id == OFFICER and who.kind == "service" else who.id


async def may_read(federation: Federation, table: TableRef, ctx: RequestContext) -> bool:
    """Not where that cannot be told either."""
    try:
        await federation.describe(table, ctx)
    except KiteError:
        return False
    return True
