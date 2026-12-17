import asyncio
from collections.abc import Awaitable

from kite_kernel import Config, Container, Denied, NotFound, RequestContext, Unavailable, build, component

from .model import KineticConfig
from .ports import Writeback


@component(uses=(Writeback,))
class Systems:
    """The external systems that actions may write to. One that is switched off is never built."""

    def __init__(self, container: Container, config: Config) -> None:
        self._container, self._systems = container, config.section(KineticConfig).systems
        self._open: dict[str, Writeback] = {}

    def open(self, name: str, ctx: RequestContext) -> Writeback:
        if (system := self._systems.get(name)) is None:
            raise NotFound(f"no system {name!r} is configured under [kinetic.systems]")
        if ctx.tenant not in system.tenants:
            raise Denied(f"this tenant may not write to {name}")
        if not system.enabled:
            raise Unavailable(f"{name} is switched off by [kinetic.systems.{name}] enabled")
        if name not in self._open:
            self._open[name] = build(Writeback, system.adapter, options=system.options, container=self._container)
        return self._open[name]


async def reach[T](answer: Awaitable[T], timeout_s: float) -> T:
    """The answer of something outside. None in time, or no connection, means that it is not known."""
    try:
        async with asyncio.timeout(timeout_s):
            return await answer
    except (TimeoutError, ConnectionError) as e:
        raise Unavailable(str(e) or "no answer in time") from e
