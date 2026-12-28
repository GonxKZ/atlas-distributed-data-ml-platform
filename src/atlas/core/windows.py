"""The rules of event time. The Flink job and the Python runtime of the light profile follow the same ones.

Flink counts time in milliseconds, so the arithmetic drops the microseconds of an event first. With
W the watermark, D the admitted disorder and H the horizon:

    W                      = min over the active partitions of (latest event time - D - 1 ms)
    a window [s, e) fires  when W >= e - 1 ms, and again for every event that enters it later
    an event is late       when event time + H <= W
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum

from atlas.core.clock import HOUR, MILLISECOND, MINUTE, Micros


@dataclass(frozen=True, slots=True)
class WindowPolicy:
    size: Micros = HOUR
    slide: Micros = 5 * MINUTE
    disorder: Micros = MINUTE
    horizon: Micros = 2 * HOUR
    future_skew: Micros = 5 * MINUTE
    idleness: Micros = 5 * MINUTE

    def __post_init__(self) -> None:
        if self.slide <= 0 or self.size % self.slide:
            raise ValueError("the size of a window must be a multiple of its slide")
        if self.horizon < self.size + self.slide:
            # Otherwise the stream could set aside an event that still belongs to the window being served.
            raise ValueError("the horizon must cover a whole window and one slide")
        if any(value % MILLISECOND for value in (self.size, self.slide, self.disorder, self.horizon)):
            raise ValueError("windows are measured in whole milliseconds")

    def ends(self, event_time: Micros) -> tuple[Micros, ...]:
        """End of every window that contains the event, oldest first."""
        last_start = event_time - event_time % self.slide
        return tuple(range(last_start + self.slide, last_start + self.size + self.slide, self.slide))

    def watermark(self, latest_event_time: Micros) -> Micros:
        return truncated(latest_event_time) - self.disorder - MILLISECOND

    def is_late(self, event_time: Micros, watermark: Micros) -> bool:
        return truncated(event_time) + self.horizon <= watermark

    def is_closed(self, window_end: Micros, watermark: Micros) -> bool:
        return watermark >= window_end - MILLISECOND

    def is_forgotten(self, window_end: Micros, watermark: Micros) -> bool:
        return watermark >= window_end - MILLISECOND + self.horizon

    def is_from_the_future(self, event_time: Micros, kafka_time: Micros) -> bool:
        return event_time > kafka_time + self.future_skew


class Verdict(StrEnum):
    COUNTED = "counted"
    DUPLICATE = "duplicate"
    LATE = "late"


@dataclass(frozen=True, slots=True, order=True)
class WindowRow:
    """Total of a window so far. Among rows of the same window, the one with most ``events`` holds."""

    window_end: Micros
    hub_id: int
    events: int
    incidents: int
    loaded: int


def truncated(instant: Micros) -> Micros:
    return instant - instant % MILLISECOND
