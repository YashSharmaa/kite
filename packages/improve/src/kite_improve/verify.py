from kite_kernel import KiteError, RequestContext, Resource, component
from pydantic import ValidationError

from .model import Check, SemanticPullRequest
from .ports import Verifier


@component(provides=(Verifier,))
class SchemaVerifier:
    """Every proposed resource must re-validate against its registered kind, and no key may be touched twice."""

    name = "schema"

    async def verify(self, spr: SemanticPullRequest, ctx: RequestContext) -> Check:
        keys = [str(k) for k in spr.touches]
        if len(keys) != len(set(keys)):
            return Check(name=self.name, passed=False, detail="a resource is changed more than once")
        for r in spr.change.upserts:
            try:
                Resource.parse(r.to_doc())
            except (KiteError, ValidationError) as e:
                return Check(name=self.name, passed=False, detail=f"{r.key}: {e}")
        return Check(name=self.name, passed=True, measures={"resources": float(len(keys))})
