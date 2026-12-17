from kite_kernel import Model, RequestContext, capability

from .model import ROLE_TYPE, Decision, Evaluation, Filter, FilterRequest
from .ports import Authorizer
from .purposes import Purposes, Stateable
from .subjects import Subjects


@capability(
    "governance.evaluate",
    effect="read",
    examples=(
        {
            "subject": {
                "type": "Kite::User",
                "id": "dana.whitfield",
                "parents": [{"type": "Kite::Role", "id": "steward"}],
            },
            "action": {"name": "decisions.precedents"},
            "resource": {"type": "Kite::Capability", "id": "decisions.precedents"},
        },
    ),
)
async def evaluate(req: Evaluation, ctx: RequestContext, *, authorizer: Authorizer) -> Decision:
    """Would policy allow this subject to perform this action on this resource, and which policies decide it?"""
    return await authorizer.evaluate(req, ctx)


@capability(
    "governance.compile_filter",
    effect="read",
    examples=(
        {
            "subject": {
                "type": "Kite::User",
                "id": "dana.whitfield",
                "parents": [{"type": "Kite::Role", "id": "steward"}],
            },
            "action": {"name": "fact.read"},
            "resource": {"type": "Kite::Fact"},
            "context": {"tenant": "demo", "approved": False, "delegated": False, "emergency": False, "scopes": []},
            "alias": "f",
        },
    ),
)
async def compile_filter(req: FilterRequest, ctx: RequestContext, *, authorizer: Authorizer) -> Filter:
    """The rows of a relation a subject may act on, as one answer: all, none, or a SQL predicate to filter by."""
    return await authorizer.compile(req, ctx)


class StateableAsk(Model):
    pass


@capability("governance.purposes", effect="read", tags=("governance", "purposes"), examples=({},))
async def stateable(req: StateableAsk, ctx: RequestContext, *, purposes: Purposes, subjects: Subjects) -> Stateable:
    """The purposes of use the caller's roles let them state, and the one a call of theirs is given when it states
    none: what a screen offers to choose from. Emergency purposes are never among them: those are stated under a
    grant."""
    who = await subjects.of(ctx)
    return await purposes.stateable([p.id for p in who.entity.parents if p.type == ROLE_TYPE], ctx)
