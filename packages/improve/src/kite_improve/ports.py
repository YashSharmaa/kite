from collections.abc import Sequence
from datetime import datetime
from typing import Protocol

from kite_kernel import RequestContext, port
from kite_kernel.ports.ir import ChangeSet

from .model import Check, Cluster, Observation, Risk, SemanticPullRequest


@port("Append-only store of observations from every surface.")
class ObservationLog(Protocol):
    async def append(self, observations: Sequence[Observation], ctx: RequestContext) -> None: ...
    async def since(self, at: datetime, ctx: RequestContext) -> Sequence[Observation]: ...


@port("Turns a cluster of observations into a Semantic Pull Request, or declines.", multi=True)
class Synthesizer(Protocol):
    name: str

    async def synthesize(self, cluster: Cluster, ctx: RequestContext) -> SemanticPullRequest | None: ...


@port(
    "Opens a change set as a proposal a person reviews: its own branch, every verifier's checks, listed by "
    "improve.proposals, merged by improve.approve and closed by improve.reject; it never reaches main by itself."
)
class ProposalDesk(Protocol):
    async def submit(
        self, change: ChangeSet, ctx: RequestContext, *, source: str, rationale: str = "", risk: Risk = "high"
    ) -> tuple[str, SemanticPullRequest]:
        """The proposal's name and its record; the change writes what the caller may write (ChangeSet.settled)."""
        ...


@port("Checks a Semantic Pull Request before promotion: schema, golden evals, regression suites.", multi=True)
class Verifier(Protocol):
    name: str

    async def verify(self, spr: SemanticPullRequest, ctx: RequestContext) -> Check: ...
