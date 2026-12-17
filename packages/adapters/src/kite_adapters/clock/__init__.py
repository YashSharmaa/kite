from datetime import UTC, datetime, timedelta

from kite_kernel import adapter
from kite_kernel.ports import Clock


@adapter(Clock, "system", vendor="kite")
class SystemClock:
    def now(self) -> datetime:
        return datetime.now(UTC)


@adapter(Clock, "manual", vendor="kite")
class ManualClock:
    """Deterministic time for replay, backfills and simulation."""

    def __init__(self, start: datetime) -> None:
        self._now = start

    def now(self) -> datetime:
        return self._now

    def advance(self, by: timedelta) -> datetime:
        self._now += by
        return self._now
