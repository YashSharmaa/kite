import asyncio
from datetime import datetime, timedelta

from kite_kernel import Config, component
from kite_kernel.ports import Clock

from .model import SignalsConfig


@component(uses=(Clock,))
class SteadyClock:
    """The time, but for a moment after the clock of this machine has jumped ahead: what is declared complete is never
    taken back, so a jump is believed only when it lasts. A machine that slept is believed as soon as that."""

    def __init__(self, clock: Clock, config: Config) -> None:
        settings = config.section(SignalsConfig)
        self._clock, self._lasts = clock, settings.poll_s
        self._jump = timedelta(seconds=settings.max_ahead_s)
        self._last: tuple[datetime, float] | None = None
        self._doubted: float | None = None  # since when, by the event loop

    def shown(self) -> datetime:
        """What the clock of this machine shows, believed or not."""
        return self._clock.now()

    def now(self) -> datetime:
        at, here = self._clock.now(), asyncio.get_running_loop().time()
        if self._last is not None:
            then, there = self._last
            expected = then + timedelta(seconds=here - there)
            if at > expected + self._jump:
                self._doubted = here if self._doubted is None else self._doubted
                if here - self._doubted < self._lasts:
                    return expected
        self._last, self._doubted = (at, here), None
        return at
