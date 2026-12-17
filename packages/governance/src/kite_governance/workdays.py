from datetime import UTC, datetime, time, timedelta
from zoneinfo import ZoneInfo

from .model import BusinessCalendar


def business_deadline(start: datetime, days: int, calendar: BusinessCalendar) -> datetime:
    """The instant the `days`-th business day after `start`'s local day ends, skipping weekends and holidays; with
    0, the end of `start`'s own day. Half-open: at the returned instant the deadline has passed."""
    zone = ZoneInfo(calendar.zone)
    day = start.astimezone(zone).date()
    while days:
        day += timedelta(days=1)
        if day.weekday() not in calendar.weekend and day not in calendar.holidays:
            days -= 1
    return datetime.combine(day + timedelta(days=1), time(), zone).astimezone(UTC)
