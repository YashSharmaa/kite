"""Steps of time, in UTC. Weeks begin on Monday."""

from collections.abc import Mapping
from datetime import UTC, datetime, timedelta

from .model import Step

_LENGTH = {"hour": timedelta(hours=1), "day": timedelta(days=1), "week": timedelta(weeks=1)}


def step_of(at: datetime, every: Step) -> datetime:
    """The beginning of the step that a moment lies in."""
    at = at.astimezone(UTC).replace(minute=0, second=0, microsecond=0)
    match every:
        case "hour":
            return at
        case "month":
            return at.replace(day=1, hour=0)
        case _:
            day = at.replace(hour=0)
            return day - timedelta(days=day.weekday()) if every == "week" else day


def moved(at: datetime, every: Step, steps: int) -> datetime:
    """The beginning of the step that is so many after the one beginning at `at`."""
    if every != "month":
        return at + steps * _LENGTH[every]
    months = at.year * 12 + at.month - 1 + steps
    return at.replace(year=months // 12, month=months % 12 + 1)


def dense(values: Mapping[datetime, float], every: Step) -> list[float | None]:
    """From the first to the last step."""
    by_step = {step_of(at, every): value for at, value in values.items()}
    at, last, found = min(by_step), max(by_step), []
    while at <= last:
        found.append(by_step.get(at))
        at = moved(at, every, 1)
    return found
