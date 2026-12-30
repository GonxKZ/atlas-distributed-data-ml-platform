"""The stream of the light profile: five tables from one checkpoint, whatever happens between two of them."""

from __future__ import annotations

from collections import Counter

import pytest

import atlas.events.api as events_api
from atlas.core.clock import HOUR, MINUTE, SECOND, ManualClock
from atlas.core.errors import ConfigurationError
from atlas.core.events import PARTITIONS, SCANS, Scan, ScanType
from atlas.core.ports import Lake
from atlas.core.settings import Paths, Profile
from atlas.events.api import encode, light_stream, replay
from atlas.lake.api import migrate
from atlas.lake.local import LocalLake
from atlas.modules import Events
from atlas.runtime import Runtime, open_runtime

_: Events = events_api

HUB = 1
HUBS = range(1, PARTITIONS + 1)
"""One for each partition: the watermark waits for all of them."""
FIVE = ("bronze.events", "bronze.rejected", "staging.parcel_scans", "silver.late", "gold.windows_live")


@pytest.fixture(autouse=True)
def tables(runtime: Runtime) -> None:
    migrate(runtime)


def _send(runtime: Runtime, *scans: Scan | bytes) -> None:
    for scan in scans:
        hub = scan.hub_id if isinstance(scan, Scan) else HUB
        runtime.events.send(SCANS, hub % PARTITIONS, str(hub).encode(), encode(scan) if isinstance(scan, Scan) else scan, {})
    runtime.events.flush(1)


def _incident(name: str, at: int, hub: int = HUB) -> Scan:
    return Scan(name, ScanType.INCIDENT, at, hub, "H01-S1")


def _beats(start: int, end: int) -> list[Scan]:
    return [Scan(f"beat-{hub}-{at}", ScanType.HEARTBEAT, at, hub, "gateway") for at in range(start, end, MINUTE) for hub in HUBS]


def _count(lake: Lake) -> dict[str, int]:
    return {name: lake.read(name).num_rows for name in FIVE}


def test_a_batch_leaves_every_message_in_its_table(runtime: Runtime, clock: ManualClock) -> None:
    start = clock.now()
    clock.advance_to(start + HOUR)
    first, last = _incident("a", start), _incident("b", start + HOUR - 2 * MINUTE)
    _send(runtime, first, first, last, b"noise", *_beats(start, start + HOUR))
    report = light_stream(runtime).run_once()
    assert (report.read, report.rejected, report.duplicates, report.late) == (364, 1, 1, 0)
    counts = _count(runtime.lake)
    assert counts == {"bronze.events": 364, "bronze.rejected": 1, "staging.parcel_scans": 2, "silver.late": 0, "gold.windows_live": report.windows}
    noise = next(row for row in runtime.lake.read("bronze.events").to_pylist() if row["event_id"] is None)
    assert noise["payload"] == b"noise"
    assert runtime.lake.read("bronze.rejected")["error_code"].to_pylist() == ["MALFORMED_PAYLOAD"]


def test_a_message_that_would_not_fit_in_its_table_stops_nobody(runtime: Runtime, clock: ManualClock) -> None:
    """Avro writes 32 and 64 bits alike, so nothing in its bytes says that the courier 3000000000 is larger than its schema admits."""
    good = Scan("a", ScanType.LOADED, clock.now(), HUB, "H01-S1", 7, "P1")
    seven, large = b"\x0e", b"\x80\xf8\x82\xad\x16"
    _send(runtime, encode(good).replace(b"H01-S1\x02" + seven, b"H01-S1\x02" + large), good)
    stream = light_stream(runtime)
    assert (stream.run_once().read, stream.run_once().read) == (2, 0)
    (rejected,) = runtime.lake.read("bronze.rejected").to_pylist()
    assert (rejected["error_code"], "3000000000" in rejected["error_detail"]) == ("CONTRACT_VIOLATION", True)
    assert runtime.lake.read("staging.parcel_scans")["courier_id"].to_pylist() == [7]


def test_another_process_goes_on_from_the_checkpoint(runtime: Runtime, clock: ManualClock) -> None:
    start = clock.now()
    clock.advance_to(start + MINUTE)
    _send(runtime, _incident("a", start), *_beats(start, start + MINUTE))
    light_stream(runtime).run_once()
    clock.advance_to(start + 2 * HOUR)
    _send(runtime, _incident("a", start), _incident("b", start + MINUTE), *_beats(start + MINUTE, start + 2 * HOUR))
    report = light_stream(runtime).run_once()
    assert (report.read, report.duplicates) == (716, 1)
    last = max(runtime.lake.read("gold.windows_live", where="events > 0").to_pylist(), key=lambda row: row["window_end"])
    assert last["incidents"] == 2


def test_late_scans_go_apart_and_windows_count_the_rest(runtime: Runtime, clock: ManualClock) -> None:
    start = clock.now()
    stream = light_stream(runtime)
    clock.advance_to(start + 3 * HOUR)
    _send(runtime, _incident("a", start + 2 * HOUR + SECOND), *_beats(start + 2 * HOUR, start + 3 * HOUR))
    stream.run_once()
    clock.advance_to(start + 3 * HOUR + 30 * MINUTE)
    _send(runtime, _incident("late", start + 30 * MINUTE), *_beats(start + 3 * HOUR, start + 3 * HOUR + 30 * MINUTE))
    report = stream.run_once()
    assert report.late == 1
    assert report.watermark == start + 3 * HOUR + 28 * MINUTE - 1000
    assert runtime.lake.read("silver.late")["event_id"].to_pylist() == ["late"]
    assert runtime.lake.read("staging.parcel_scans")["event_id"].to_pylist() == ["a"]
    windows = runtime.lake.read("gold.windows_live", where="events = 0")
    assert windows.num_rows > 0, "a hub without scans has windows with nothing"
    full = runtime.lake.read("gold.windows_live", where="events > 0").to_pylist()
    ends = {(row["window_end"] - row["window_start"]).total_seconds() for row in full}
    assert ends == {3600.0}
    assert len(full) == 12


def test_a_run_without_messages_writes_nothing(runtime: Runtime, clock: ManualClock) -> None:
    stream = light_stream(runtime)
    _send(runtime, _incident("a", clock.now()))
    stream.run_once()
    heads = {name: runtime.lake.head(name) for name in FIVE}
    assert stream.run_once().read == 0
    assert {name: runtime.lake.head(name) for name in FIVE} == heads
    signed = [entry.summary for entry in runtime.lake.history("bronze.events") if "flink.job-id" in entry.summary]
    assert [entry["flink.max-committed-checkpoint-id"] for entry in signed] == ["1"]


@pytest.mark.parametrize("entered", [False, True], ids=["never entered", "entered without an answer"])
@pytest.mark.parametrize("table", ["bronze.events", "staging.parcel_scans", "gold.windows_live"])
def test_a_death_between_two_tables_loses_and_repeats_nothing(
    runtime: Runtime, clock: ManualClock, monkeypatch: pytest.MonkeyPatch, table: str, entered: bool
) -> None:
    start = clock.now()
    write, stream = LocalLake.append, light_stream(runtime)
    clock.advance_to(start + 3 * HOUR)
    _send(runtime, *_beats(start + 2 * HOUR, start + 3 * HOUR))
    stream.run_once()

    def die(self: LocalLake, name: str, *args: object, **options: object) -> int:
        if name == table:
            if entered:
                write(self, name, *args, **options)  # type: ignore[arg-type]
            raise KeyboardInterrupt
        return write(self, name, *args, **options)  # type: ignore[arg-type]

    clock.advance_to(start + 4 * HOUR)
    _send(runtime, _incident("a", start + 3 * HOUR), _incident("late", start), b"noise", *_beats(start + 3 * HOUR, start + 4 * HOUR))
    monkeypatch.setattr(LocalLake, "append", die)
    with pytest.raises(KeyboardInterrupt):
        stream.run_once()
    monkeypatch.undo()
    light_stream(runtime).run_once()
    counts = _count(runtime.lake)
    assert (counts["bronze.events"], counts["bronze.rejected"], counts["staging.parcel_scans"], counts["silver.late"]) == (723, 1, 1, 1)
    positions = Counter((row["partition"], row["offset"]) for row in runtime.lake.read("bronze.events").to_pylist())
    assert set(positions.values()) == {1}
    windows = Counter(tuple(row.values()) for row in runtime.lake.read("gold.windows_live").to_pylist())
    assert set(windows.values()) == {1}


def test_only_the_light_profile_has_it(runtime: Runtime) -> None:
    with open_runtime(profile=Profile.FULL, paths=Paths(runtime.paths.home)) as full, pytest.raises(ConfigurationError, match="Flink"):
        light_stream(full)


def test_an_unknown_fix_is_not_a_replay_of_nothing(runtime: Runtime) -> None:
    with pytest.raises(ConfigurationError, match="scale"):
        replay(runtime, "scale", actor="test")
