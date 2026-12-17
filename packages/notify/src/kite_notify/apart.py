"""One bad item never stops the others, and nothing that went wrong is passed over in silence."""

import logging
from collections.abc import Awaitable, Callable, Iterable

from kite_kernel import KiteError

log = logging.getLogger(__name__)


def said(error: Exception) -> str:
    return error.message if isinstance(error, KiteError) else type(error).__name__


async def each[T](what: str, items: Iterable[T], work: Callable[[T], Awaitable[object]]) -> list[str]:
    """Does it for every item. Returns what went wrong, each cause once."""
    trouble = dict[str, None]()
    for item in items:
        try:
            await work(item)
        except Exception as e:
            which = item if isinstance(item, str) else "one of them"  # anything else may name a person
            log.warning("%s: %s failed: %s", what, which, said(e), exc_info=not isinstance(e, KiteError))
            trouble[f"{what}: {said(e)}"] = None
    return list(trouble)
