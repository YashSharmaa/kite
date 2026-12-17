from contextlib import suppress

from kite_kernel import NotFound, Principal, RequestContext, adapter, component
from kite_process import Decision, ObjectRef, Step, TransitionGuard

from kite_kinetic.model import ProcessMove, Ruling, Standing, Waiver
from kite_kinetic.ports import ProcessGuard


@component(uses=(TransitionGuard,), provides=(ProcessGuard,))
@adapter(ProcessGuard, "process", vendor="kite")
class ProcedureGuard:
    """Asks the procedures in force of the process layer."""

    def __init__(self, guard: TransitionGuard) -> None:
        self._guard = guard

    async def check(self, move: ProcessMove, ctx: RequestContext, *, asked_by: Principal) -> Ruling:
        return _ruling(move, await self._guard.check(_step(move), ctx, asked_by=asked_by))

    async def commit(
        self, move: ProcessMove, ctx: RequestContext, *, idempotency_key: str, asked_by: Principal
    ) -> Ruling:
        key = idempotency_key
        return _ruling(move, await self._guard.commit(_step(move), ctx, idempotency_key=key, asked_by=asked_by))

    async def undo(self, move: ProcessMove, ctx: RequestContext, *, idempotency_key: str) -> None:
        with suppress(NotFound):
            await self._guard.undo(move.process, ctx, idempotency_key=idempotency_key)


def _step(move: ProcessMove) -> Step:
    objects = tuple(ObjectRef(type=type_, id=id_) for type_, id_ in sorted(move.objects.items()))
    return Step(process=move.process, activity=move.activity, objects=objects)


def _ruling(move: ProcessMove, decision: Decision) -> Ruling:
    reasons = [f"{v.reason} (first: {', '.join(v.missing)})" if v.missing else v.reason for v in decision.violations]
    holds = {kind for part in (*decision.violations, *decision.objects) for kind in part.holds}
    states = {each.object.type: each.before or "" for each in decision.objects}
    waived = tuple(Waiver.model_validate(each.model_dump()) for each in decision.waived)
    if not decision.legal and not waived:  # the guard only watches
        waived = tuple(Waiver(rule=v.rule, override="", granted_by="") for v in decision.violations)
    standing = Standing(objects=move.objects, states=states, waived=waived, holds=tuple(sorted(holds)))
    return Ruling(
        allowed=decision.allowed,
        reasons=tuple(reasons),
        rule=decision.model,
        holds=tuple(sorted({kind for v in decision.violations for kind in v.holds})),
        standing=standing if decision.allowed else None,
    )
