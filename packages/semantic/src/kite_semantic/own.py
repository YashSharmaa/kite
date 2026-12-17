"""Value-set membership in federated queries, under the source `kite`, where the fabric is installed."""

from collections.abc import Sequence

from kite_fabric import OwnTables
from kite_kernel import ArrowStream, ColumnInfo, NotFound, RequestContext, TableInfo, TableRef, component

from .meanings import CODE_GROUPS, SCHEMA, Meanings

GROUPS = TableInfo(
    ref=CODE_GROUPS,
    columns=tuple(ColumnInfo(name=f.name, arrow_type=str(f.type), nullable=f.nullable) for f in SCHEMA),
    comment="Each code of a value set, over the days one code map version decides it; valid_to null: still open.",
)


@component(uses=(Meanings,), provides=(OwnTables,))
class CodeGroupTables:
    """`kite.semantic.code_groups` to semi-join events by code and day of service, cut as `Meanings` cuts it."""

    def __init__(self, meanings: Meanings) -> None:
        self._meanings = meanings

    async def tables(self, ctx: RequestContext) -> Sequence[TableInfo]:
        return (GROUPS,)

    async def read(self, ref: TableRef, ctx: RequestContext) -> ArrowStream:
        if ref != CODE_GROUPS:
            raise NotFound(f"table {ref} not found", table=str(ref))
        return await self._meanings.code_groups(ctx)
