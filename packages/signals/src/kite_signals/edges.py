from collections.abc import Sequence
from datetime import datetime

import pyarrow as pa
from kite_graph import FactQuery, KnowledgeGraph
from kite_kernel import ArrowStream, AsOf, RequestContext, Unavailable, component

from .ports import SignalEdges

_SCHEMA = pa.schema([("src", pa.string()), ("dst", pa.string()), ("weight", pa.float64())])
_LIMIT = 10_000  # facts one query may return


@component(uses=(KnowledgeGraph,), provides=(SignalEdges,))
class FactEdges:
    """Facts as edges, weighted by belief. For graphs whose relations fit in one query. All of them, whoever asks: where
    a signal has arrived is kept for everybody, and each answer is cut to its caller."""

    def __init__(self, graph: KnowledgeGraph) -> None:
        self._graph = graph

    async def edges(self, relations: Sequence[str], at: datetime, ctx: RequestContext) -> ArrowStream:
        query = FactQuery(predicates=tuple(relations), as_of=AsOf(valid=at), limit=_LIMIT)
        facts = await self._graph.facts(query, ctx, whole=True)
        if len(facts) >= _LIMIT:
            raise Unavailable(f"{', '.join(relations)} have more than {_LIMIT} facts; bind a bulk source of edges")
        rows = [{"src": fact.subject, "dst": fact.object, "weight": fact.belief} for fact in facts if fact.object]
        return pa.Table.from_pylist(rows, _SCHEMA)
