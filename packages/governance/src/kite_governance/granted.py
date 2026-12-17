"""Whom a call made under an emergency grant may be about: the records and the entity of that grant, nobody else."""

from kite_kernel import RequestContext, component
from kite_privacy.ports import GrantedPeople

from .emergency import EmergencyAccess
from .subjects import Subjects


@component(uses=(Subjects, EmergencyAccess), provides=(GrantedPeople,))
class GrantedByEmergency:
    """The grant must be the caller's own and active now: an ended, revoked or someone else's grant raises Denied."""

    def __init__(self, subjects: Subjects, emergency: EmergencyAccess) -> None:
        self._subjects, self._emergency = subjects, emergency

    async def named(self, ctx: RequestContext) -> frozenset[str] | None:
        if not (stated := self._emergency.stated(ctx.scopes)):
            return None
        who = await self._subjects.of(ctx)
        grant = await self._emergency.usable(stated, ctx, who.entity.key, who.actor)
        entity = grant.scope.entity
        return frozenset((*grant.scope.records, *((entity.id,) if entity else ())))
