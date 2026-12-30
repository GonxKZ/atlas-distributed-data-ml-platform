"""What the stream job does with each valid event, written to be read and compared.

The light profile runs this class. The Flink job must give the same rows for the same sequence of events and
watermarks; ``tests/golden/windows`` holds the sequences that both of them replay.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field

from atlas.core.clock import Micros
from atlas.core.events import Scan, ScanType
from atlas.core.windows import Verdict, WindowPolicy, WindowRow

BEGINNING: Micros = -(1 << 62)


class PartitionClock:
    """Watermark of the source: the slowest partition decides, and a silent one stops counting after a while."""

    def __init__(self, policy: WindowPolicy, partitions: Iterable[int], now: Micros) -> None:
        self._policy = policy
        self._latest = dict.fromkeys(partitions, BEGINNING)
        self._heard = dict.fromkeys(self._latest, now)
        self._watermark = BEGINNING

    def observe(self, partition: int, event_time: Micros, now: Micros) -> None:
        self._latest[partition] = max(self._latest[partition], self._policy.watermark(event_time))
        self._heard[partition] = now

    def watermark(self, now: Micros) -> Micros:
        active = [mark for partition, mark in self._latest.items() if now - self._heard[partition] < self._policy.idleness]
        if active:
            self._watermark = max(self._watermark, min(active))
        return self._watermark


@dataclass(slots=True)
class _Window:
    events: int = 0
    incidents: int = 0
    loaded: int = 0
    waiting: bool = True
    """Its timer is set. A window that already fired sets it again only if an event enters before the watermark."""


@dataclass(slots=True)
class Processed:
    verdict: Verdict
    rows: Sequence[WindowRow] = field(default_factory=tuple[WindowRow, ...])


class WindowOperator:
    def __init__(self, policy: WindowPolicy) -> None:
        self._policy = policy
        self._watermark = BEGINNING
        self._expiry_of_id: dict[str, Micros] = {}
        self._windows: dict[tuple[Micros, int], _Window] = defaultdict(_Window)

    def process(self, scan: Scan) -> Processed:
        beat = scan.event_type is ScanType.HEARTBEAT
        if self._policy.is_late(scan.event_time, self._watermark):
            return Processed(Verdict.LATE)
        if not beat:
            if scan.event_id in self._expiry_of_id:
                return Processed(Verdict.DUPLICATE)
            self._expiry_of_id[scan.event_id] = scan.event_time + self._policy.horizon
        rows: list[WindowRow] = []
        for end in self._policy.ends(scan.event_time):
            known = (end, scan.hub_id) in self._windows
            window = self._windows[end, scan.hub_id]
            window.events += not beat
            window.incidents += scan.event_type is ScanType.INCIDENT
            window.loaded += scan.event_type is ScanType.LOADED
            if not self._policy.is_closed(end, self._watermark):
                window.waiting = True
            elif not (beat and known):  # an extra heartbeat would only repeat the last row
                window.waiting = False
                rows.append(_row(end, scan.hub_id, window))
        return Processed(Verdict.COUNTED, rows)

    def advance(self, watermark: Micros) -> list[WindowRow]:
        """Move event time forward: close windows, then forget ids and windows that nothing can change any more."""
        self._watermark = max(self._watermark, watermark)
        rows: list[WindowRow] = []
        for (end, hub), window in sorted(self._windows.items(), key=lambda item: item[0]):
            if window.waiting and self._policy.is_closed(end, self._watermark):
                window.waiting = False
                rows.append(_row(end, hub, window))
        for key in [key for key in self._windows if self._policy.is_forgotten(key[0], self._watermark)]:
            del self._windows[key]
        for event_id in [event_id for event_id, expiry in self._expiry_of_id.items() if expiry <= self._watermark]:
            del self._expiry_of_id[event_id]
        return rows

    def snapshot(self) -> Mapping[str, object]:
        """State of a checkpoint, ready for JSON. The watermark is not part of it: Flink computes it again too."""
        windows = [[end, hub, w.events, w.incidents, w.loaded, w.waiting] for (end, hub), w in self._windows.items()]
        return {"ids": dict(self._expiry_of_id), "windows": windows}

    @classmethod
    def restore(cls, policy: WindowPolicy, ids: Mapping[str, Micros], windows: Iterable[tuple[int, int, int, int, int, bool]]) -> WindowOperator:
        operator = cls(policy)
        operator._expiry_of_id.update(ids)
        for end, hub, events, incidents, loaded, waiting in windows:
            operator._windows[end, hub] = _Window(events, incidents, loaded, waiting)
        return operator


def current(rows: Iterable[WindowRow]) -> dict[tuple[Micros, int], WindowRow]:
    """The row that holds for each window: totals only grow, so it is the one with most events."""
    best: dict[tuple[Micros, int], WindowRow] = {}
    for row in rows:
        known = best.get((row.window_end, row.hub_id))
        if known is None or row.events > known.events:
            best[row.window_end, row.hub_id] = row
    return best


def _row(end: Micros, hub: int, window: _Window) -> WindowRow:
    return WindowRow(end, hub, window.events, window.incidents, window.loaded)
