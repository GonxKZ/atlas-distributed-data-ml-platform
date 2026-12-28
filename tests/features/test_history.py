"""The past that is rebuilt has to be the one that the platform would have written if it had been there."""

from __future__ import annotations

from dataclasses import replace
from random import Random
from typing import Any

import pytest

from atlas.core.clock import DAY, HOUR, MINUTE, ManualClock, Micros, to_datetime
from atlas.core.errors import ConfigurationError
from atlas.core.events import PARTITIONS, SCANS, Scan, ScanType
from atlas.core.ports import Lake
from atlas.events.api import encode, light_stream
from atlas.features.api import open_publisher, rebuild_history, views
from atlas.lake.api import PUBLISHED, migrate
from atlas.runtime import Runtime
from tests.tables import SPECS, old_scans, put

pytestmark = pytest.mark.usefixtures("recorded")

HUBS = range(1, PARTITIONS + 1)
TICK = 30 * MINUTE


def _states(lake: Lake, table: str) -> list[dict[str, Any]]:
    return sorted(lake.read(table).to_pylist(), key=lambda row: (row["available_at"], row["key"]))


def _day_of_scans(start: Micros, hours: int) -> list[tuple[Micros, Scan]]:
    """Some readings arrive in seconds and the others wait for hours in a scanner without coverage."""
    random, found = Random(3), list[tuple[Micros, Scan]]()
    for number in range(400):
        at = start + random.randrange(hours * HOUR)
        delay = random.randrange(HOUR // 2, 4 * HOUR) if random.random() < 0.3 else random.randrange(1, MINUTE)
        kind = random.choice((ScanType.INCIDENT, ScanType.LOADED, ScanType.DELIVERED))
        found.append((at + delay, Scan(f"scan {number}", kind, at, random.choice(HUBS), "S1", 7, f"P{number}")))
    return sorted(found, key=lambda item: item[0])


def test_the_past_is_the_one_that_the_platform_would_have_written(runtime: Runtime, clock: ManualClock) -> None:
    start, hours = clock.now(), 5
    uploads = [(at, scan) for at, scan in _day_of_scans(start, hours) if at <= start + hours * HOUR]
    migrate(runtime)
    old_scans(runtime.lake, uploads)
    view = views()["hub_activity_v1"]
    stream, before = light_stream(runtime), start - 1
    with open_publisher(runtime) as publisher:
        for tick in range(start + TICK, start + hours * HOUR + 1, TICK):
            clock.advance_to(tick)
            beats = [Scan(f"beat {hub} {at}", ScanType.HEARTBEAT, at, hub, "gateway") for at in range(tick - TICK, tick + 1, MINUTE) for hub in HUBS]
            for scan in (*(scan for at, scan in uploads if before < at <= tick), *beats):
                runtime.events.send(SCANS, scan.hub_id % PARTITIONS, b"", encode(scan), {})
            runtime.events.flush(1)
            before = tick
            stream.run_once()
            publisher.run_once()
    written = rebuild_history(runtime, view)
    real, rebuilt = _states(runtime.lake, view.log), _states(runtime.lake, "gold.hub_activity_v1_history")
    assert written == len(rebuilt) == 2 * hours * len(HUBS)
    assert rebuilt == real
    assert any(row["incidents"] for row in rebuilt)

    rebuild_history(runtime, view)
    assert _states(runtime.lake, "gold.hub_activity_v1_history") == rebuilt


def test_an_hour_without_readings_is_a_zero_and_not_a_gap(runtime: Runtime, clock: ManualClock) -> None:
    start = clock.now()
    ends = [
        (start + MINUTE, Scan("first", ScanType.LOADED, start, 1, "S1")),
        (start + 3 * HOUR, Scan("last", ScanType.INCIDENT, start + 3 * HOUR - 1, 2, "S1")),
    ]
    old_scans(runtime.lake, ends)
    clock.advance_to(start + DAY)
    rebuild_history(runtime, views()["hub_activity_v1"])
    rows = _states(runtime.lake, "gold.hub_activity_v1_history")
    assert {row["key"] for row in rows} == {1, 2}
    assert [row["loaded"] for row in rows if row["key"] == 1] == [1, 1, 0, 0, 0, 0]
    assert max(row["available_at"] for row in rows) == to_datetime(start + 3 * HOUR), "after the last upload there is nothing to say"


def test_a_rate_can_be_read_when_its_night_ends(runtime: Runtime, clock: ManualClock) -> None:
    now = clock.now()
    rows = [
        {"courier_id": 1, "event_at": to_datetime(now - days * DAY), "late_rate_28d": None if days == 2 else 0.1 * (days + 1), "deliveries_28d": 9}
        for days in (2, 1, 0)
    ]
    snapshot = put(runtime.lake, SPECS["gold.courier_daily"], rows)
    runtime.lake.tag("gold.courier_daily", PUBLISHED, snapshot)
    put(runtime.lake, SPECS["gold.courier_daily"], [{**rows[1], "late_rate_28d": 0.9}])  # nobody has published this one
    view = views()["courier_history_v1"]
    assert rebuild_history(runtime, view) == 2
    found = [(row["event_at"], row["available_at"], row["late_rate_28d"]) for row in _states(runtime.lake, "gold.courier_history_v1_history")]
    assert found == [
        (to_datetime(now - 2 * DAY), to_datetime(now - 2 * DAY + TICK), None),
        (to_datetime(now - DAY), to_datetime(now - DAY + TICK), pytest.approx(0.2)),
    ], "the rate of this midnight is not there yet"


def test_nobody_invents_the_past_of_another_source(runtime: Runtime) -> None:
    view = replace(views()["hub_activity_v1"], name="rain_v1", source="gold.hub_weather")
    with pytest.raises(ConfigurationError, match=r"gold\.hub_weather"):
        rebuild_history(runtime, view)
