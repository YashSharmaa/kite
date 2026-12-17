"""Which ids stand for people. Identity knows what kind of thing a record or a golden entity is; one that it does not
know counts as a person, because a proposal is kept for good."""

import asyncio
import re
from collections import defaultdict
from collections.abc import Collection, Mapping
from typing import Any, cast

import pyarrow as pa
from kite_identity import Crosswalk
from kite_kernel import RequestContext
from kite_kernel.ports import SubjectCipher

_THING = re.compile(
    r"ge_|(?!term:|metric:|model:)[^:/]+:[^/]+/."
)  # a golden id, or a record key: source:namespace.table/key


class _NoCrosswalk:
    """Without the identity layer nobody is known, so whatever looks like a record counts as a person."""

    async def moves(self, ids: Collection[str], ctx: RequestContext) -> pa.Table:
        return pa.table({"record": pa.array([], pa.string()), "entity": pa.array([], pa.string())})

    async def typed(self, records: Collection[str], ctx: RequestContext) -> pa.Table:
        return pa.table({"record": pa.array([], pa.string()), "entity_type": pa.array([], pa.string())})

    async def people(self, ctx: RequestContext) -> Mapping[str, bool]:
        return {}


NO_CROSSWALK = cast(Crosswalk, cast(Any, _NoCrosswalk()))


async def people_among(
    ids: Collection[str], crosswalk: Crosswalk, cipher: SubjectCipher, ctx: RequestContext
) -> set[str]:
    erased = set(await cipher.erased(ids, ctx))
    things = {id for id in ids if _THING.match(id)} - erased
    if not things:
        return erased
    moves = (await asyncio.to_thread(pa.table, await crosswalk.moves(things, ctx))).to_pylist()
    records = {row["record"] for row in moves} | {id for id in things if not id.startswith("ge_")}
    typed = (await asyncio.to_thread(pa.table, await crosswalk.typed(records, ctx))).to_pylist()
    kind = {row["record"]: row["entity_type"] for row in typed}
    kinds: defaultdict[str, set[str]] = defaultdict(set)
    for record, type_ in kind.items():
        kinds[record].add(type_)
    for row in moves:
        if row["record"] in kind:
            kinds[row["entity"]].add(kind[row["record"]])
    people = await crosswalk.people(ctx)
    return erased | {t for t in things if not kinds[t] or any(people.get(k, True) for k in kinds[t])}
