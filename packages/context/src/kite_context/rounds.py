"""What one round of looking after watches reads once, however many of them ask for it."""

import asyncio
from collections.abc import Awaitable, Callable, Generator, Hashable, Iterable, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any

from kite_kernel import RequestContext

_round: ContextVar[dict[Hashable, Any] | None] = ContextVar("kite.context.round", default=None)


@contextmanager
def one_round() -> Generator[None]:
    """Begin it after whatever is looked for has been written: what it has read does not change within it."""
    token = _round.set({})
    try:
        yield
    finally:
        _round.reset(token)


async def once[T](key: Hashable, read: Callable[[], Awaitable[T]]) -> T:
    """Outside a round everything is read anew."""
    if (known := _round.get()) is None:
        return await read()
    if key not in known:
        known[key] = asyncio.ensure_future(read())
    return await asyncio.shield(known[key])


async def each[K, V](
    key: Hashable, asked: Iterable[K], read: Callable[[list[K]], Awaitable[Mapping[K, V]]]
) -> Mapping[K, V]:
    """As `once`, of many: those that nobody in this round has asked for yet are read together."""
    wanted = list(dict.fromkeys(asked))
    if (known := _round.get()) is None:
        return await read(wanted) if wanted else {}
    found = known.setdefault(key, {})
    if new := [k for k in wanted if k not in found]:
        found.update(await read(new))
    return found


def caller(ctx: RequestContext) -> str:
    """Whoever asks, with everything that their rights follow from."""
    return ctx.model_dump_json(exclude={"traceparent", "deadline"})
