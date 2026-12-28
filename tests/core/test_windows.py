"""Event time: the operator against a plain count, crashes included."""

from __future__ import annotations

from collections import Counter
from random import Random

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from atlas.core.clock import HOUR, MILLISECOND, MINUTE, SECOND, Micros
from atlas.core.events import Scan, ScanType
from atlas.core.windows import Verdict, WindowPolicy, WindowRow
from atlas.events.operator import BEGINNING, PartitionClock, WindowOperator, current

POLICY = WindowPolicy()
T0 = 1_780_000_200_000_000 - 1_780_000_200_000_000 % HOUR
KINDS = (ScanType.INCIDENT, ScanType.LOADED, ScanType.DELIVERED)


def scan(event_id: str, at: Micros, kind: ScanType = ScanType.INCIDENT, hub: int = 1) -> Scan:
    return Scan(event_id, kind, at, hub, "s1")


def test_an_event_belongs_to_every_window_that_contains_it() -> None:
    ends = POLICY.ends(T0 + 7 * MINUTE)
    assert len(ends) == 12
    assert ends[0] == T0 + 10 * MINUTE
    assert ends[-1] == T0 + 65 * MINUTE
    assert all(end - POLICY.size <= T0 + 7 * MINUTE < end for end in ends)
    assert POLICY.ends(T0)[0] == T0 + 5 * MINUTE, "a window does not contain its own end"


@pytest.mark.parametrize("wrong", [{"slide": 7 * MINUTE}, {"horizon": HOUR}, {"disorder": 1500}])
def test_a_policy_that_would_lose_events_does_not_exist(wrong: dict[str, int]) -> None:
    with pytest.raises(ValueError, match="window"):
        WindowPolicy(**wrong)


@given(st.integers(0, 10**12), st.integers(0, 10**12))
def test_what_the_stream_sets_aside_is_older_than_the_window_being_served(offset: int, ahead: int) -> None:
    event_time, watermark = T0 + offset, T0 + offset + ahead
    if POLICY.is_late(event_time, watermark):
        newest_closed = (watermark + MILLISECOND) // POLICY.slide * POLICY.slide
        assert max(POLICY.ends(event_time)) < newest_closed


def test_an_hour_without_incidents_has_a_window_with_zero_while_the_hub_is_alive() -> None:
    operator, rows = WindowOperator(POLICY), list[WindowRow]()
    rows += operator.process(scan("a", T0 + MINUTE)).rows
    for beat in range(0, 3 * HOUR, 30 * SECOND):
        rows += operator.process(scan(f"beat-{beat}", T0 + beat, ScanType.HEARTBEAT)).rows
        rows += operator.advance(POLICY.watermark(T0 + beat))
    last = max(current(rows).values())
    assert (last.events, last.incidents) == (0, 0)
    assert current(rows)[T0 + HOUR, 1].incidents == 1


def test_a_late_event_corrects_its_window_and_a_heartbeat_does_not_repeat_it() -> None:
    operator = WindowOperator(POLICY)
    operator.process(scan("a", T0 + MINUTE))
    operator.advance(T0 + 2 * HOUR)
    corrected = operator.process(scan("b", T0 + 2 * MINUTE))
    assert corrected.verdict is Verdict.COUNTED
    assert [row.events for row in corrected.rows] == [2] * 12
    assert not operator.process(scan("beat", T0 + 3 * MINUTE, ScanType.HEARTBEAT)).rows
    assert operator.process(scan("b", T0 + 2 * MINUTE)).verdict is Verdict.DUPLICATE
    operator.advance(T0 + 2 * HOUR + 2 * MINUTE)
    assert operator.process(scan("b", T0 + 2 * MINUTE)).verdict is Verdict.LATE


def arrivals(seed: int, count: int) -> list[tuple[Micros, int, Scan]]:
    """(arrival, partition, scan) in the order of arrival: most on time, some very late, some repeated."""
    random, out = Random(seed), list[tuple[Micros, int, Scan]]()
    for number in range(count):
        at, hub = T0 + random.randrange(4 * HOUR), random.randrange(1, 5)
        delay = random.randrange(MINUTE) if random.random() < 0.7 else random.randrange(6 * HOUR)
        event = scan(f"e{number}", at, random.choice(KINDS), hub)
        out.append((at + delay, hub % 2, event))
        if random.random() < 0.1:
            out.append((at + delay + random.randrange(4 * HOUR), hub % 2, event))
    for beat in range(0, 12 * HOUR, 5 * MINUTE):
        out += [(T0 + beat, hub % 2, scan(f"beat{beat}-{hub}", T0 + beat, ScanType.HEARTBEAT, hub)) for hub in range(1, 5)]
    return sorted(out, key=lambda item: (item[0], item[2].event_id))


def replay(events: list[tuple[Micros, int, Scan]], crashes: set[int], checkpoint_every: int) -> tuple[list[WindowRow], dict[str, Verdict]]:
    """Run the operator like the job does: rows only count once a checkpoint ends, and a crash goes back to the last one."""
    operator, clock = WindowOperator(POLICY), PartitionClock(POLICY, (0, 1), T0)
    committed, pending, verdicts = list[WindowRow](), list[WindowRow](), dict[str, Verdict]()
    saved, saved_verdicts, position, saved_position = operator.snapshot(), dict(verdicts), 0, 0
    while position < len(events):
        if position in crashes:
            crashes.discard(position)
            operator = WindowOperator.restore(POLICY, **saved)  # type: ignore[arg-type]
            clock = PartitionClock(POLICY, (0, 1), events[saved_position][0])
            pending, verdicts, position = [], dict(saved_verdicts), saved_position
            continue
        now, partition, event = events[position]
        done = operator.process(event)
        pending += done.rows
        # A repeated event can come back after the horizon: it is set aside, and its first copy still counts.
        if event.event_type is not ScanType.HEARTBEAT and (done.verdict is Verdict.COUNTED or event.event_id not in verdicts):
            verdicts[event.event_id] = done.verdict
        clock.observe(partition, event.event_time, now)
        pending += operator.advance(clock.watermark(now))
        position += 1
        if position % checkpoint_every == 0:
            committed, pending = committed + pending, []
            saved, saved_verdicts, saved_position = operator.snapshot(), dict(verdicts), position
    return committed + pending + operator.advance(events[-1][0] + 10 * HOUR), verdicts


def counted_by_hand(events: list[tuple[Micros, int, Scan]], counted: set[str]) -> Counter[tuple[Micros, int]]:
    unique = {event.event_id: event for _, _, event in events if event.event_id in counted}
    return Counter((end, event.hub_id) for event in unique.values() for end in POLICY.ends(event.event_time))


@settings(max_examples=25, deadline=None)
@given(st.integers(0, 10**6))
def test_every_window_ends_with_the_events_that_were_not_set_aside(seed: int) -> None:
    events = arrivals(seed, 150)
    rows, verdicts = replay(events, set(), 400)
    expected = counted_by_hand(events, {event_id for event_id, verdict in verdicts.items() if verdict is Verdict.COUNTED})
    got = {key: row.events for key, row in current(rows).items() if row.events}
    assert got == dict(expected)


@settings(max_examples=25, deadline=None)
@given(st.integers(0, 10**6), st.sets(st.integers(1, 5000), min_size=1, max_size=4), st.integers(50, 900))
def test_crashes_change_no_window_except_those_the_batch_recomputes(seed: int, crashes: set[int], checkpoint_every: int) -> None:
    events = arrivals(seed, 150)
    calm, verdicts = replay(events, set(), checkpoint_every)
    shaken, _ = replay(events, set(crashes), checkpoint_every)
    late = {event.event_id: event for _, _, event in events if verdicts.get(event.event_id) is Verdict.LATE}
    touched = {(end, event.hub_id) for event in late.values() for end in POLICY.ends(event.event_time)}
    before, after = current(calm), current(shaken)
    assert {key: row for key, row in before.items() if key not in touched} == {key: row for key, row in after.items() if key not in touched}
    assert all(after[key].events >= before[key].events for key in before)


def test_a_silent_partition_stops_holding_event_time_only_after_a_while() -> None:
    clock = PartitionClock(POLICY, (0, 1), T0)
    clock.observe(0, T0 + HOUR, T0)
    assert clock.watermark(T0 + 4 * MINUTE) == BEGINNING
    clock.observe(0, T0 + HOUR, T0 + 5 * MINUTE)
    assert clock.watermark(T0 + 5 * MINUTE) == T0 + HOUR - POLICY.disorder - MILLISECOND
