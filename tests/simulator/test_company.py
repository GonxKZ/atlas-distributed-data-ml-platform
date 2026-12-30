"""The company shows its sources little by little, sends its readings, asks for its parcels and does what it is told."""

from __future__ import annotations

import csv
import json
import sqlite3
from collections import Counter
from collections.abc import Iterator
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import atlas.simulator.api as simulator_api
from atlas.core.clock import DAY, HOUR, MINUTE, ManualClock, Micros, from_datetime
from atlas.core.errors import ConfigurationError
from atlas.core.events import PARTITIONS, SCANS, Accepted, Message, Rejected, RejectionCode, ScanType
from atlas.core.predictions import Decision, Prediction, PredictionRequest
from atlas.core.settings import Paths, Profile
from atlas.events.api import decoder, open_event_log
from atlas.modules import Company, Simulator, WorldSpec
from atlas.runtime import Runtime
from atlas.simulator.api import open_company
from atlas.simulator.world import World, build_world

_: Simulator = simulator_api


@pytest.fixture
def spec(clock: ManualClock) -> WorldSpec:
    return WorldSpec(seed=11, start=clock.now() - 20 * DAY, days=22, parcels_per_day=60, live_from=clock.now())


@pytest.fixture
def world(spec: WorldSpec) -> World:
    return build_world(spec)


@pytest.fixture
def company(runtime: Runtime, spec: WorldSpec) -> Iterator[Company]:
    with open_company(spec, runtime.paths) as company:
        yield company


def _parquet(path: Path) -> pa.Table:
    return pq.read_table(path)  # pyright: ignore[reportUnknownMemberType]


def _orders(runtime: Runtime) -> dict[str, tuple[float, datetime]]:
    with sqlite3.connect(runtime.paths.feed / "company.db") as connection:
        rows = connection.execute("select parcel_id, distance_km, updated_at from orders").fetchall()
    return {parcel: (km, datetime.fromisoformat(at).replace(tzinfo=UTC)) for parcel, km, at in rows}


def _messages(runtime: Runtime) -> list[Message]:
    return list(runtime.events.read(SCANS, dict.fromkeys(range(PARTITIONS), 0), 10**7))


def test_the_database_only_shows_the_last_version_of_each_order(runtime: Runtime, company: Company, world: World, spec: WorldSpec) -> None:
    parcels = world.parcels
    i = int(np.flatnonzero(parcels.corrected_at)[0])
    name, visible_at = parcels.names[i], parcels.created_at + parcels.visible_after
    company.advance(runtime.events, int(visible_at[i]) - 1)
    assert name not in _orders(runtime), "its transaction is still open"
    company.advance(runtime.events, int(visible_at[i]))
    first = _orders(runtime)
    assert len(first) == int((visible_at <= visible_at[i]).sum())
    assert (first[name][0], from_datetime(first[name][1])) == (parcels.first_distance_km[i], parcels.created_at[i])
    company.advance(runtime.events, spec.live_from)
    second = _orders(runtime)[name]
    assert (second[0], from_datetime(second[1])) == (parcels.distance_km[i], parcels.corrected_at[i])


def test_the_rates_go_up_in_the_middle_and_a_column_changes_its_name(runtime: Runtime, company: Company, spec: WorldSpec) -> None:
    company.advance(runtime.events, spec.start)
    assert len(list((runtime.paths.feed / "rates").iterdir())) == 1
    company.advance(runtime.events, spec.live_from)
    first, second = sorted((runtime.paths.feed / "rates").iterdir())
    old, new = (list(csv.DictReader(path.open(encoding="utf-8"), delimiter=";")) for path in (first, second))
    assert old[0].keys() ^ new[0].keys() == {"late_penalty", "delay_penalty"}
    assert (old[4]["parcel_type"], old[4]["late_penalty"], old[4]["reassign_cost"]) == ("pallet", "75,00", "20,00")
    assert new[4]["delay_penalty"] == "77,25"
    assert (old[0]["valid_from"], new[0]["valid_from"]) == (str(datetime.fromtimestamp(spec.start / 1e6, UTC).date()), new[4]["valid_from"])


def test_what_was_uploaded_before_the_platform_is_in_files_with_the_old_names(runtime: Runtime, company: Company, world: World, spec: WorldSpec) -> None:
    files = sorted((runtime.paths.feed / "scan_history").iterdir())
    history = [row for file in files for row in _parquet(file).to_pylist()]
    assert len(files) == 3
    assert set(history[0]) == {"scan_id", "scan_type", "scanned_at", "depot_id", "device_id", "driver_id", "package_id", "uploaded_at"}
    assert all(row["uploaded_at"] < datetime.fromtimestamp(spec.live_from / 1e6, UTC) for row in history)
    kinds = Counter(row["scan_type"] for row in history)
    assert kinds["incident"] == int((world.incidents.uploaded_at < spec.live_from).sum())
    assert len({row["scan_id"] for row in history}) == len(history)


def test_every_reading_reaches_the_stream_and_the_defects_are_extra(
    runtime: Runtime, company: Company, world: World, spec: WorldSpec, clock: ManualClock
) -> None:
    sent = 0
    for hour in range(1, 25):
        clock.advance_to(spec.live_from + hour * HOUR)
        sent += company.advance(runtime.events, clock.now())
    results = [decoder().decode(message) for message in _messages(runtime)]
    assert len(results) == sent
    good = [result for result in results if isinstance(result, Accepted)]
    counts = Counter(result.scan.event_id for result in good if result.scan.event_type is not ScanType.HEARTBEAT)
    assert max(counts.values()) == 2, "some readings are sent twice"
    incidents = {result.scan.event_id for result in good if result.scan.event_type is ScanType.INCIDENT}
    uploaded = world.incidents.uploaded_at
    assert len(incidents) == int(((uploaded >= spec.live_from) & (uploaded < spec.live_from + DAY)).sum())
    beats = Counter(result.scan.hub_id for result in good if result.scan.event_type is ScanType.HEARTBEAT)
    assert beats == dict.fromkeys(range(1, 13), 24 * 60 + 1)
    codes = Counter(result.code for result in results if isinstance(result, Rejected))
    assert set(codes) == {RejectionCode.EVENT_TIME_IN_FUTURE, RejectionCode.MALFORMED_PAYLOAD}
    assert all(result.message.position.partition == result.scan.hub_id % PARTITIONS for result in good)


def _asked(company: Company, until: Micros) -> list[tuple[Micros, PredictionRequest]]:
    return list(company.requests_until(until))


def test_every_parcel_is_asked_once_when_it_is_loaded_with_what_was_known_then(company: Company, world: World, spec: WorldSpec) -> None:
    parcels = world.parcels
    first, second = _asked(company, spec.live_from + 12 * HOUR), _asked(company, spec.live_from + DAY)
    moments = [moment for moment, _ in (*first, *second)]
    assert moments == sorted(moments) == parcels.loaded_at[(parcels.loaded_at >= spec.live_from) & (parcels.loaded_at < spec.live_from + DAY)].tolist()
    index = {name: i for i, name in enumerate(parcels.names)}
    for moment, request in (*first, *second):
        i = index[request.parcel_id]
        known = parcels.first_distance_km[i] if parcels.corrected_at[i] > moment else parcels.distance_km[i]
        assert request.distance_km == pytest.approx(known)
        assert from_datetime(request.promised_at) == parcels.promised_at[i]
        assert request.courier_id % 12 == request.hub_id % 12


def _delivered(runtime: Runtime) -> dict[str, Micros]:
    results = (decoder().decode(message) for message in _messages(runtime))
    scans = [result.scan for result in results if isinstance(result, Accepted)]
    return {str(scan.parcel_id): scan.event_time for scan in scans if scan.event_type is ScanType.DELIVERED}


def test_a_parcel_that_is_reassigned_arrives_on_time(runtime: Runtime, company: Company, world: World, spec: WorldSpec, clock: ManualClock) -> None:
    parcels = world.parcels
    index = {name: i for i, name in enumerate(parcels.names)}
    asked = _asked(company, spec.live_from + DAY)
    late = [request for _, request in asked if parcels.late[index[request.parcel_id]]]
    moved, left = late[0], late[1]
    for request, decision in ((moved, Decision.REASSIGN), (left, Decision.HOLDOUT)):
        company.obey(Prediction(prediction_id="p", request_id=request.request_id, score=0.9, decision=decision, model="late_delivery", version=1))
    clock.advance_to(spec.live_from + 2 * DAY)
    company.advance(runtime.events, clock.now())
    arrived = _delivered(runtime)
    assert arrived[moved.parcel_id] == parcels.arrives_on_time_at[index[moved.parcel_id]]
    if left.parcel_id in arrived:
        assert arrived[left.parcel_id] == parcels.arrives_late_at[index[left.parcel_id]]


def test_the_truth_stays_apart(runtime: Runtime, company: Company, world: World, spec: WorldSpec, clock: ManualClock) -> None:
    truth = runtime.paths.home / "truth"
    parcels = _parquet(truth / "parcels.parquet").to_pydict()
    assert parcels["risk"] == world.parcels.risk.tolist()
    assert company.risk(["P000003", "P000001"]).tolist() == [world.parcels.risk[2], world.parcels.risk[0]]
    clock.advance_to(spec.live_from + HOUR)
    company.advance(runtime.events, clock.now())
    lines = [json.loads(line) for line in (truth / "sent.jsonl").read_text(encoding="utf-8").splitlines()]
    results = (decoder().decode(message) for message in _messages(runtime))
    good = {result.scan.event_id for result in results if isinstance(result, Accepted) and result.scan.event_type is not ScanType.HEARTBEAT}
    assert {line["event_id"] for line in lines} == good
    assert len(lines) == len(good)


def test_the_folder_of_another_world_is_not_mixed(runtime: Runtime, company: Company, spec: WorldSpec) -> None:
    with open_company(spec, runtime.paths):
        pass
    with pytest.raises(ConfigurationError, match="another world"), open_company(replace(spec, seed=12), runtime.paths):
        pass


def test_a_company_without_heartbeats(clock: ManualClock, spec: WorldSpec, tmp_path_factory: pytest.TempPathFactory) -> None:
    paths = Paths(tmp_path_factory.mktemp("quiet"))
    events = open_event_log(Profile.LIGHT, paths, clock)
    clock.advance_to(spec.live_from + 10 * MINUTE)
    with open_company(replace(spec, beat=None), paths) as company:
        company.advance(events, clock.now())
    kinds = {
        result.scan.event_type for m in events.read(SCANS, dict.fromkeys(range(PARTITIONS), 0), 10**6) if isinstance(result := decoder().decode(m), Accepted)
    }
    assert ScanType.HEARTBEAT not in kinds
