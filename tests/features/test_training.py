"""The rows that a model learns from, with what could be read and, on purpose, with what had happened."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

import numpy as np
import pytest

from atlas.core.clock import DAY, HOUR, MINUTE, Micros, to_datetime
from atlas.core.events import Scan, ScanType
from atlas.core.features import MISSING, Entity, TrainingSet
from atlas.core.models import Period
from atlas.core.tables import feature_log, training_table
from atlas.features.api import training_set, views
from atlas.features.matrix import build_matrix
from atlas.lake.api import PUBLISHED
from atlas.modules import Join
from atlas.runtime import Runtime
from tests.tables import SPECS, put

pytestmark = pytest.mark.usefixtures("recorded")

VIEWS = views()
TRAINING = training_table({name: view.features for name, view in sorted(VIEWS.items())})
STATES = {name: feature_log(name, view.features) for name, view in VIEWS.items()}


def _asked(name: str, at: Micros, **more: object) -> dict[str, object]:
    """A request with the last state of its hub and with a courier that nobody knows."""
    row: dict[str, object] = {
        "request_id": name,
        "parcel_id": f"P-{name}",
        "hub_id": 1,
        "courier_id": 7,
        "zone_id": 3,
        "requested_at": to_datetime(at),
        "promised_at": to_datetime(at + 8 * HOUR),
        "distance_km": 5.0,
        "parcel_type": "small",
        "is_late": False,
        "weight": 1.0,
        "closed_at": to_datetime(at + 3 * DAY),
        "hub_activity_v1__event_at": to_datetime(at - 20 * MINUTE),
        "hub_activity_v1__available_at": to_datetime(at - 10 * MINUTE),
        "hub_activity_v1__incidents": 2.0,
        "hub_activity_v1__loaded": 5.0,
    }
    return row | more


def _publish(runtime: Runtime, rows: list[dict[str, object]], rates: Sequence[tuple[int, Micros, float]] = ()) -> int:
    lake = runtime.lake
    head = put(lake, TRAINING, rows)
    snapshots = {TRAINING.name: head, "gold.labels": put(lake, SPECS["gold.labels"], [])}
    for name, spec in STATES.items():
        states = [
            {"key": key, "event_at": to_datetime(at), "revision": 0, "available_at": to_datetime(at + 30 * MINUTE), "late_rate_28d": value}
            for key, at, value in (rates if name == "courier_history_v1" else ())
        ]
        states_table = type(spec)(f"gold.{name}_states", spec.schema, spec.key, "dbt")
        snapshots[states_table.name] = put(lake, states_table, states)
    for name, snapshot in snapshots.items():
        lake.tag(name, PUBLISHED, snapshot)
    return head


def test_the_rows_of_a_period_in_the_order_of_time(runtime: Runtime) -> None:
    start = runtime.clock.now() - 10 * DAY
    rows = [
        _asked("b", start + HOUR, is_late=True, weight=10.0),
        _asked("a", start + HOUR, courier_history_v1__event_at=to_datetime(start), courier_history_v1__available_at=to_datetime(start + MINUTE)),
        _asked("first", start),
        _asked("before", start - 1),
        _asked("after", start + 2 * HOUR),
    ]
    head = _publish(runtime, rows)
    data = training_set(runtime, Period(start, start + 2 * HOUR))
    assert list(data.request_id) == ["first", "a", "b"]
    assert list(data.parcel_id) == ["P-first", "P-a", "P-b"]
    assert data.requests.requested_at.tolist() == [start, start + HOUR, start + HOUR]
    assert data.requests.promised_at.tolist() == [start + 8 * HOUR, start + 9 * HOUR, start + 9 * HOUR]
    assert {entity: keys.tolist() for entity, keys in data.keys.items()} == {Entity.HUB: [1, 1, 1], Entity.COURIER: [7, 7, 7], Entity.ZONE: [3, 3, 3]}
    assert (data.late.tolist(), data.weight.tolist()) == ([0.0, 0.0, 1.0], [1.0, 1.0, 10.0])
    assert data.closed_at.tolist() == [start + 3 * DAY, start + 3 * DAY + HOUR, start + 3 * DAY + HOUR]
    rates = data.joined["courier_history_v1"]
    assert rates.event_at.tolist() == [MISSING, start, MISSING]
    assert np.isnan(rates.values).all()
    assert data.joined["hub_activity_v1"].values.tolist() == [[2.0, 5.0]] * 3
    assert data.snapshots.keys() == {TRAINING.name, "gold.labels", "gold.hub_activity_v1_states", "gold.courier_history_v1_states"}
    assert data.snapshots[TRAINING.name] == head


def test_an_older_version_can_be_read_again(runtime: Runtime) -> None:
    start = runtime.clock.now() - 10 * DAY
    _publish(runtime, [_asked("a", start)])
    period = Period(start, start + DAY)
    first = training_set(runtime, period)
    _publish(runtime, [_asked("b", start + HOUR)])
    assert list(training_set(runtime, period).request_id) == ["a", "b"]
    again = training_set(runtime, period, at=first.snapshots)
    assert again.digest() == first.digest()
    assert again.snapshots == first.snapshots


def _scan(kind: ScanType, at: Micros, uploaded: Micros, hub: int = 1) -> Mapping[str, Any]:
    scan = Scan(f"{kind} {at} {hub}", kind, at, hub, "S1")
    fields = {name: getattr(scan, name) for name in ("event_id", "hub_id", "scanner_id")}
    return {**fields, "event_type": kind.value, "event_time": to_datetime(at), "kafka_time": to_datetime(uploaded), "origin": "stream"}


def test_the_wrong_join_counts_what_nobody_could_read_yet(runtime: Runtime) -> None:
    start = runtime.clock.now() - 10 * DAY
    asked = start + 5 * HOUR + 7 * MINUTE  # its window goes from 4:05 to 5:05
    scans = [
        _scan(ScanType.INCIDENT, start + 4 * HOUR + 5 * MINUTE, start + 9 * HOUR),
        _scan(ScanType.INCIDENT, start + 5 * HOUR, start + 5 * HOUR + 1),
        _scan(ScanType.LOADED, start + 5 * HOUR + 1, start + 5 * HOUR + 2),
        _scan(ScanType.DELIVERED, start + 5 * HOUR, start + 5 * HOUR + 1),
        _scan(ScanType.INCIDENT, start + 4 * HOUR, start + 4 * HOUR + 1),
        _scan(ScanType.INCIDENT, start + 5 * HOUR + 6 * MINUTE, start + 5 * HOUR + 6 * MINUTE),
        _scan(ScanType.INCIDENT, start + 5 * HOUR, start + 5 * HOUR + 1, hub=2),
    ]
    snapshot = put(runtime.lake, SPECS["silver.parcel_scans"], scans)
    runtime.lake.tag("silver.parcel_scans", PUBLISHED, snapshot)
    rates = [(7, start, 0.1), (7, asked - MINUTE, 0.4), (7, asked + MINUTE, 0.9)]
    _publish(runtime, [_asked("a", asked), _asked("quiet", asked + 3 * HOUR)], rates)
    period = Period(start, start + DAY)

    right, wrong = (training_set(runtime, period, join=join) for join in (Join.VISIBLE, Join.HAPPENED))
    activity = wrong.joined["hub_activity_v1"]
    assert activity.event_at.tolist() == [start + 5 * HOUR + 5 * MINUTE, start + 8 * HOUR + 5 * MINUTE]
    assert activity.available_at.tolist() == [start + 9 * HOUR, start + 8 * HOUR + 5 * MINUTE], "the last of its readings arrived four hours later"
    assert activity.values.tolist() == [[2.0, 1.0], [0.0, 0.0]]
    history = wrong.joined["courier_history_v1"]
    assert history.values.tolist() == [[0.4], [0.9]]
    assert history.available_at.tolist() == [asked + 29 * MINUTE, asked + 31 * MINUTE]
    assert wrong.digest() != right.digest()
    assert wrong.late.tolist() == right.late.tolist()
    assert wrong.request_id == right.request_id


def test_an_empty_period_is_an_empty_set(runtime: Runtime) -> None:
    _publish(runtime, [])
    data: TrainingSet = training_set(runtime, Period(0, 1))
    assert len(data) == 0


def test_a_training_set_becomes_a_matrix(runtime: Runtime) -> None:
    from atlas.features.api import services

    start = runtime.clock.now() - 10 * DAY
    _publish(runtime, [_asked("a", start)])
    service = services()["late_delivery_v1"]
    data = training_set(runtime, Period(start, start + 1))
    row = dict(zip(service.columns, build_matrix(data.requests, data.joined, service)[0], strict=True))
    assert (row["distance_km"], row["hours_to_promise"], row["hub_activity_v1__incidents"]) == (5.0, 8.0, 2.0)
    assert row["courier_history_v1__late_rate_28d"] != pytest.approx(0), "a courier without history is unknown, not perfect"
