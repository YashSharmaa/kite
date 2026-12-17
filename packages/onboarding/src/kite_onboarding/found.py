"""What profiling saw of a table, for the layers that decide about it."""

from collections.abc import Mapping, Sequence

from kite_fabric import FoundKeys
from kite_kernel import RequestContext, TableRef, component
from kite_kernel.ports import ObjectStore

from .model import Profile, plain
from .shelf import Shelf


@component(uses=(ObjectStore,), provides=(FoundKeys,))
class SeenKeys:
    """Columns in which no value came twice in the rows that were looked at."""

    def __init__(self, shelf: Shelf) -> None:
        self._shelf = shelf

    async def unique(self, tables: Sequence[TableRef], ctx: RequestContext) -> Mapping[TableRef, frozenset[str]]:
        profiles = [await self._shelf.get(Profile, plain(table), ctx) for table in dict.fromkeys(tables)]
        return {p.table: frozenset(s.name for s in p.columns if s.unique) for p in profiles if p}
