from collections.abc import Collection, Sequence
from typing import Protocol

from kite_kernel.context import RequestContext
from kite_kernel.registry import port


@port("Seals personal values under the key of their record, before they are hashed and stored.", key="cipher")
class SubjectCipher(Protocol):
    async def seal(
        self, records: Sequence[str], values: Sequence[str | None], ctx: RequestContext
    ) -> Sequence[str | None]:
        """The same value of the same record always gives the same text. Raises Denied for an erased record."""
        ...

    async def open(
        self, records: Sequence[str], values: Sequence[str | None], ctx: RequestContext
    ) -> Sequence[str | None]:
        """None for what was erased. Values that were never sealed come back as they are."""
        ...

    async def erased(self, records: Collection[str], ctx: RequestContext) -> set[str]:
        """Those that a source must not bring back. Loads leave them out."""
        ...

    async def epoch(self, ctx: RequestContext) -> int:
        """Grows whenever a key is destroyed. Part of the key of every cache that holds what was opened."""
        ...


class NoCipher:
    """For installations without people's data: everything stays as it is."""

    async def seal(
        self, records: Sequence[str], values: Sequence[str | None], ctx: RequestContext
    ) -> Sequence[str | None]:
        return values

    async def open(
        self, records: Sequence[str], values: Sequence[str | None], ctx: RequestContext
    ) -> Sequence[str | None]:
        return values

    async def erased(self, records: Collection[str], ctx: RequestContext) -> set[str]:
        return set()

    async def epoch(self, ctx: RequestContext) -> int:
        return 0


NO_CIPHER = NoCipher()
