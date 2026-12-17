from collections.abc import AsyncIterator, Sequence
from typing import Protocol

from kite_kernel import RequestContext, port

from .model import Events, ExportLineage, Job, Moment, RecordedLineage, RecordLineage, Trace, TraceQuery, Unread


@port("What one layer computes from what.", multi=True)
class LineageFeed(Protocol):
    name: str  # its jobs are told apart from those of others by this

    async def version(self, ctx: RequestContext) -> str:
        """Another one whenever `jobs` would say something else."""
        ...

    def jobs(self, ctx: RequestContext) -> AsyncIterator[Job | Unread]:
        """Everything it computes now. What is missing has ended, unless it is Unread."""
        ...


@port("When one person's values were stated, shown or sent, as the layer that keeps the proof tells it.", multi=True)
class PersonTrail(Protocol):
    async def moments(self, person: str, ctx: RequestContext) -> Sequence[Moment]:
        """Cut like every answer of that layer, for this caller and purpose."""
        ...


@port("Where things come from and where they go, over every layer and source, and in and out as OpenLineage.")
class Lineage(Protocol):
    async def trace(self, query: TraceQuery, ctx: RequestContext) -> Trace: ...
    async def export(self, request: ExportLineage, ctx: RequestContext) -> Events: ...
    async def record(self, request: RecordLineage, ctx: RequestContext) -> RecordedLineage: ...
