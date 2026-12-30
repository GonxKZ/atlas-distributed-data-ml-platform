"""The publisher dies at every delicate point. What was visible online and what the log says must be the same."""

from __future__ import annotations

from bisect import bisect_right
from collections.abc import Callable, Iterable, Mapping, Sequence
from random import Random
from typing import Any

import pyarrow as pa
from hypothesis import given, settings
from hypothesis import strategies as st

from atlas.core.clock import HOUR, MINUTE, ManualClock, Micros
from atlas.core.features import Entity, FeatureService, FeatureView, Joined, PublishedState, Reads, State, supersedes
from atlas.core.ports import ByContent, Numbered, RefMove, Snapshot
from atlas.core.tables import STREAM_TABLES, Policy, TableSpec, feature_log
from atlas.features.publisher import Publisher

VIEW = FeatureView("hub_activity_v1", Entity.HUB, ("incidents", "loaded"), 2 * HOUR, "gold.windows_live", Reads.APPENDS, "window_end", "events")
WINDOWS = next(spec.schema for spec in STREAM_TABLES if spec.name == "gold.windows_live")
T0 = 1_780_000_000_000_000


class CrashError(Exception):
    pass


class MemoryLake:
    """The part of the port that the publisher uses. A commit can enter and still look like a failure."""

    def __init__(self, crash: Callable[[str], None]) -> None:
        self.commits: dict[str, list[pa.Table]] = {VIEW.source: [], VIEW.log: []}
        self._crash = crash

    def head(self, name: str, ref: str = "main") -> int | None:
        return len(self.commits[name]) or None

    def added(self, name: str, since: int | None, until: int) -> pa.Table:
        return pa.concat_tables(self.commits[name][since or 0 : until])

    def read(self, name: str, *, at: int | str | None = None, columns: Sequence[str] | None = None, where: str | None = None) -> pa.Table:
        table = pa.concat_tables(
            [feature_log(VIEW.name, VIEW.features).schema.empty_table() if name == VIEW.log else WINDOWS.empty_table(), *self.commits[name]]
        )
        return table.select(list(columns)) if columns else table

    def append(self, name: str, rows: pa.Table, *, note: Mapping[str, str] | None = None) -> int:
        self._crash("before the commit")
        self.commits[name].append(rows)
        self._crash("commit entered, answer lost")
        return len(self.commits[name])

    def ensure(self, spec: TableSpec) -> None: ...
    def names(self) -> tuple[str, ...]: ...
    def policy(self, name: str) -> Policy | None: ...
    def history(self, name: str) -> tuple[Snapshot, ...]: ...
    def append_once(self, name: str, rows: pa.Table, batch: Numbered | ByContent) -> bool: ...
    def append_new(self, name: str, rows: pa.Table, key: Sequence[str]) -> int: ...
    def replace(self, name: str, rows: pa.Table, *, where: str | None = None) -> int: ...
    def tag(self, name: str, tag: str, snapshot_id: int, keep_days: int | None = None) -> None: ...
    def drop_ref(self, name: str, ref: str) -> None: ...
    def move_refs(self, moves: Sequence[RefMove]) -> None: ...


class MemoryOnline:
    """Remembers every state that anybody could have read. It can die with only part of a batch written."""

    def __init__(self, crash: Callable[[str], None]) -> None:
        self.states: dict[int, PublishedState] = {}
        self.seen: list[PublishedState] = []
        self._crash = crash

    def read(self, view: FeatureView, keys: Sequence[int]) -> Mapping[int, PublishedState | None]:
        return {key: self.states.get(key) for key in keys}

    def write(self, view: FeatureView, rows: Sequence[PublishedState]) -> None:
        for row in rows:
            self._crash("half of the batch online")
            self.states[row.key] = row
            self.seen.append(row)
        self._crash("online, not in the log")

    def join(self, service: FeatureService, keys: Mapping[Entity, int]) -> Joined: ...
    def close(self) -> None: ...


class MemoryCursors:
    def __init__(self, crash: Callable[[str], None]) -> None:
        self.value: int | None = None
        self._crash = crash

    def get(self, view: str, source: str) -> int | None:
        return self.value

    def set(self, view: str, source: str, snapshot_id: int) -> None:
        self._crash("in the log, cursor not moved")
        self.value = snapshot_id


class Held:
    def check(self) -> None: ...


def window(hub: int, end: Micros, events: int, incidents: int) -> dict[str, Any]:
    return {"hub_id": hub, "window_start": end - HOUR, "window_end": end, "events": events, "incidents": incidents, "loaded": events - incidents}


def logged(lake: MemoryLake) -> list[PublishedState]:
    table = lake.read(VIEW.log)
    table = table.set_column(1, "event_at", table["event_at"].cast(pa.int64())).set_column(3, "available_at", table["available_at"].cast(pa.int64()))
    return [PublishedState(r["key"], r["event_at"], r["revision"], (r["incidents"], r["loaded"]), r["available_at"]) for r in table.to_pylist()]


def play(seed: int, crash_rate: float, *, same_process: bool) -> tuple[MemoryLake, MemoryOnline, MemoryCursors, list[dict[str, Any]], ManualClock]:
    random, clock = Random(seed), ManualClock(T0)
    armed = [True]

    def crash(point: str) -> None:
        if armed[0] and random.random() < crash_rate:
            raise CrashError(point)

    lake, online, cursors, everything = MemoryLake(crash), MemoryOnline(crash), MemoryCursors(crash), list[dict[str, Any]]()

    def new() -> Publisher:
        return Publisher(VIEW, lake, online, cursors=cursors, clock=clock, lease=Held())

    publisher, totals = new(), dict[tuple[int, Micros], tuple[int, int]]()
    for step in range(40):
        clock.advance_to(T0 + step * 5 * MINUTE)
        rows = list[dict[str, Any]]()
        for hub in range(1, 5):
            end = T0 + (step - (random.randrange(4) if random.random() < 0.4 else 0)) * 5 * MINUTE
            events, incidents = totals.get((hub, end), (0, 0))
            more = random.randrange(4)
            totals[hub, end] = (events + more, incidents + random.randrange(more + 1))
            rows.append(window(hub, end, *totals[hub, end]))
            if random.random() < 0.2 and events:  # a restart of the stream emits part of a window it had forgotten
                rows.append(window(hub, end, 1, 1))
        random.shuffle(rows)
        lake.commits[VIEW.source].append(pa.Table.from_pylist(rows, schema=WINDOWS))
        everything += rows
        try:
            publisher.run()
        except CrashError:
            publisher = publisher if same_process else new()
    armed[0] = False
    publisher.run()
    return lake, online, cursors, everything, clock


def newest(rows: Iterable[dict[str, Any]]) -> dict[int, tuple[Micros, int]]:
    best: dict[int, tuple[Micros, int]] = {}
    for row in rows:
        best[row["hub_id"]] = max(best.get(row["hub_id"], (0, 0)), (row["window_end"], row["events"]))
    return best


@settings(max_examples=60, deadline=None)
@given(st.integers(0, 10**6), st.booleans())
def test_the_log_holds_exactly_what_was_visible(seed: int, same_process: bool) -> None:
    lake, online, cursors, everything, clock = play(seed, 0.15, same_process=same_process)
    assert sorted(logged(lake), key=repr) == sorted(online.seen, key=repr), "one line in the log per state that somebody could read"
    assert {key: (state.event_at, state.revision) for key, state in online.states.items()} == newest(everything), "a partial window never wins"

    for key in online.states:
        stamps = [state.available_at for state in logged(lake) if state.key == key]
        assert stamps == sorted(set(stamps)), "the stamps of a key only grow"

    cursors.value = None
    clock.advance_to(clock.now() + MINUTE)
    assert Publisher(VIEW, lake, online, cursors=cursors, clock=clock, lease=Held()).run() == 0, "losing the cursor changes nothing"


def test_the_last_line_of_the_log_is_what_a_request_would_have_read() -> None:
    lake, online, *_ = play(7, 0.0, same_process=True)
    log = [state for state in logged(lake) if state.key == 1]
    visible = [state for state in online.seen if state.key == 1]
    for moment in range(T0, T0 + 4 * HOUR, 7 * MINUTE):
        position = bisect_right([state.available_at for state in log], moment)
        served = [state for state in visible if state.available_at <= moment]
        assert (log[position - 1] if position else None) == (served[-1] if served else None)


def test_the_revision_travels_even_when_the_values_do_not_change() -> None:
    online = PublishedState(1, 100, 13, (4.0,), 200)
    assert supersedes(State(1, 100, 14, (4.0,)), online)
    assert not supersedes(State(1, 100, 13, (4.0,)), online)
    assert not supersedes(State(1, 100, 1, (1.0,)), online)
    assert not supersedes(State(1, 99, 50, (9.0,)), online)
    assert supersedes(State(1, 100, 13, (None,)), online), "a recalculated night can also become empty"
