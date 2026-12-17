import asyncio

from kite_improve import Check, SemanticPullRequest, Verifier
from kite_kernel import RequestContext, component

from .machine import Machine
from .model import ProcessModel
from .soundness import Search


@component(provides=(Verifier,))
class SoundnessVerifier:
    """No procedure that can deadlock gets past review, and the reviewer sees how far the search went."""

    name = "process-soundness"

    async def verify(self, spr: SemanticPullRequest, ctx: RequestContext) -> Check:
        passed, details, measures = True, [], {}
        for resource in spr.change.upserts:
            if isinstance(model := resource.spec, ProcessModel):
                found = await asyncio.to_thread(Search(Machine(model)).run)
                passed &= found.objection(model) is None
                details.append(f"{resource.key}: {found.report(model)}")
                measures[f"{resource.key} objects per type"] = float(found.objects_per_type)
        return Check(name=self.name, passed=passed, detail="\n".join(details), measures=measures)
