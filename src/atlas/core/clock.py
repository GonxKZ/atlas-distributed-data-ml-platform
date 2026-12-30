"""Time inside Atlas: microseconds since 1970 in UTC, read from a clock that can be replaced.

Iceberg stores microseconds, so nothing is rounded on the way. Everything that stamps a row takes the clock
as an argument, because the light profile replays weeks in minutes.
"""

from __future__ import annotations

import time
from datetime import UTC, date, datetime, timedelta
from typing import Final, Protocol

type Micros = int

MILLISECOND: Final = 1_000
SECOND: Final = 1_000 * MILLISECOND
MINUTE: Final = 60 * SECOND
HOUR: Final = 60 * MINUTE
DAY: Final = 24 * HOUR

_EPOCH: Final = datetime(1970, 1, 1, tzinfo=UTC)
_TICK: Final = timedelta(microseconds=1)


class Clock(Protocol):
    def now(self) -> Micros: ...


class SystemClock:
    def now(self) -> Micros:
        return time.time_ns() // 1_000


class ManualClock:
    """The clock of a replay. It only moves forward."""

    def __init__(self, start: Micros) -> None:
        self._now = start

    def now(self) -> Micros:
        return self._now

    def advance_to(self, instant: Micros) -> None:
        if instant < self._now:
            raise ValueError(f"the clock is at {self._now} and cannot go back to {instant}")
        self._now = instant


def to_datetime(instant: Micros) -> datetime:
    return _EPOCH + timedelta(microseconds=instant)


def from_datetime(moment: datetime) -> Micros:
    if moment.tzinfo is None:
        raise ValueError(f"{moment.isoformat()} has no time zone")
    return (moment - _EPOCH) // _TICK


def utc_day(instant: Micros) -> date:
    return to_datetime(instant).date()


def midnight(day: date) -> Micros:
    """First instant of a UTC day."""
    return (day - _EPOCH.date()).days * DAY
