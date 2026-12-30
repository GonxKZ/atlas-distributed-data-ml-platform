"""From a source to a prediction, and from a prediction back to the messages that moved it."""

from __future__ import annotations

from typing import Any

import pytest
from sqlalchemy import insert

import atlas.lineage.api as lineage_api
from atlas.core.clock import DAY, HOUR, MINUTE, Micros, to_datetime
from atlas.core.control import model_events
from atlas.core.errors import ConfigurationError
from atlas.core.events import SCANS, Accepted, Message, Position, Scan, ScanType
from atlas.core.lineage import DatasetRef, LineageEvent, RunState, source, table
from atlas.core.models import MODEL, ModelEventKind
from atlas.core.predictions import Decision, PredictionRecord, records_table
from atlas.core.tables import feature_log
from atlas.events.api import decoder, encode
from atlas.features.api import views
from atlas.lineage.api import load_events, reaches, trace
from atlas.modules import Lineage
from atlas.runtime import Runtime, step
from tests.tables import SPECS, put

_: Lineage = lineage_api

ORDERS, BRONZE, SILVER, GOLD = source("orders"), table("bronze.orders"), table("silver.orders"), table("gold.predictions")


def _run(origin: DatasetRef, target: DatasetRef, state: RunState = RunState.COMPLETE) -> LineageEvent:
    return LineageEvent("job", "run", state, 0, (origin,), (target,))


def test_a_source_reaches_what_was_written_from_it() -> None:
    way = [_run(ORDERS, BRONZE), _run(BRONZE, SILVER), _run(SILVER, GOLD)]
    assert reaches(way, ORDERS, GOLD)
    assert reaches(way, BRONZE, GOLD)
    assert not reaches(way, GOLD, ORDERS)
    assert not reaches(way, source("holidays"), GOLD)
    assert not reaches([], ORDERS, GOLD)


def test_a_run_that_did_not_finish_takes_nothing_anywhere() -> None:
    assert not reaches([_run(ORDERS, BRONZE), _run(BRONZE, GOLD, RunState.FAIL)], ORDERS, GOLD)
    assert not reaches([_run(ORDERS, BRONZE), _run(BRONZE, GOLD, RunState.START)], ORDERS, GOLD)


def test_who_read_before_it_arrived_does_not_have_it() -> None:
    assert not reaches([_run(BRONZE, GOLD), _run(ORDERS, BRONZE)], ORDERS, GOLD)
    assert reaches([_run(BRONZE, GOLD), _run(ORDERS, BRONZE), _run(BRONZE, GOLD)], ORDERS, GOLD)


def test_the_events_come_back_in_the_order_in_which_they_happened(recorded: Runtime) -> None:
    with step(recorded, "first", inputs=[ORDERS], outputs=[BRONZE]):
        pass
    with step(recorded, "second", inputs=[BRONZE]) as current:
        current.outputs.append(table("gold.predictions", 7))
    events = load_events(recorded)
    assert [(event.job, event.state) for event in events] == [
        ("first", RunState.START),
        ("first", RunState.COMPLETE),
        ("second", RunState.START),
        ("second", RunState.COMPLETE),
    ]
    assert reaches(events, ORDERS, GOLD)


HUB, COURIER = 3, 12
SNAPSHOTS = {"gold.training_set": 11, "gold.labels": 12}


def _messages(runtime: Runtime, scans: list[tuple[Scan, Micros]]) -> None:
    """What the stream leaves of some scans, each one with the moment in which it arrived."""
    events: list[dict[str, Any]] = []
    staging: list[dict[str, Any]] = []
    for offset, (scan, arrived) in enumerate(scans):
        position = {"topic": SCANS, "partition": scan.hub_id, "offset": offset, "kafka_time": arrived}
        fields = {name: getattr(scan, name) for name in Scan.__slots__}
        staging.append(fields | position)
        described = {"event_id": scan.event_id, "event_type": scan.event_type.value, "event_time": scan.event_time}
        events.append(position | described | {"key": None, "headers": None, "schema_fingerprint": None, "payload": encode(scan)})
    put(runtime.lake, SPECS["bronze.events"], events)
    put(runtime.lake, SPECS["staging.parcel_scans"], staging)


def _record(now: Micros, **changes: Any) -> PredictionRecord:
    end = now - 10 * MINUTE
    fields: dict[str, Any] = {"prediction_id": "11111111-1111-5111-8111-111111111111", "request_id": "a", "parcel_id": "P1"}
    fields |= {"hub_id": HUB, "courier_id": COURIER, "zone_id": 1, "requested_at": now, "feature_service": "late_delivery_v1"}
    fields |= {"model_name": MODEL, "model_version": 2, "model_sha256": "a" * 64, "shadow_of": None, "score": 0.4, "decision": Decision.KEEP}
    fields |= {"request_inputs": {"distance_km": "7.4", "parcel_type": "small", "promised_at": to_datetime(now + 6 * HOUR).isoformat()}}
    fields |= {"joined_values": {"hub_activity_v1__incidents": 2, "hub_activity_v1__loaded": 1, "courier_history_v1__late_rate_28d": None}}
    fields |= {"joined_event_at": {"hub_activity_v1": end, "courier_history_v1": None}}
    fields |= {"joined_available_at": {"hub_activity_v1": end + 5 * MINUTE, "courier_history_v1": None}}
    fields |= {"vector": (7.4, 12, 0, 6, 1, 2, 1, None), "latency_ms": 3.5, "service_version": "0.1.0"}
    return PredictionRecord.model_validate(fields | changes)


@pytest.fixture
def answered(recorded: Runtime) -> PredictionRecord:
    """A prediction with everything that is known of it in the lake and in the control tables."""
    now = recorded.clock.now()
    record = _record(now)
    end = now - 10 * MINUTE

    def scan(name: str, kind: ScanType, happened: Micros, hub: int = HUB) -> Scan:
        return Scan(name, kind, happened, hub, "H03-S1", COURIER if kind is ScanType.LOADED else None, "P1" if kind is ScanType.LOADED else None)

    _messages(
        recorded,
        [
            (scan("before", ScanType.INCIDENT, end - HOUR - 1), end),
            (scan("first", ScanType.INCIDENT, end - HOUR), end),
            (scan("of another hub", ScanType.INCIDENT, end - MINUTE, 4), end),
            (scan("load", ScanType.LOADED, end - 30 * MINUTE), end),
            (scan("' or hub_id = 3 --", ScanType.INCIDENT, end - 1), end + 5 * MINUTE),
            (scan("at the end", ScanType.INCIDENT, end), end),
            (scan("not there yet", ScanType.INCIDENT, end - MINUTE), end + 5 * MINUTE + 1),
        ],
    )
    activity = views()["hub_activity_v1"]
    states = [(1, end + MINUTE, 1.0), (3, end + 5 * MINUTE, 2.0), (4, end + 6 * MINUTE, 3.0)]
    log = [{"key": HUB, "event_at": end, "revision": n, "available_at": at, "incidents": value, "loaded": 1.0} for n, at, value in states]
    put(recorded.lake, feature_log(activity.name, activity.features), log)
    recorded.lake.ensure(SPECS["gold.predictions"])
    recorded.lake.append("gold.predictions", records_table([record]))
    line = {"model": MODEL, "version": 2, "sha256": "a" * 64, "recipe": "logistic", "event": ModelEventKind.REGISTERED.value, "actor": "somebody"}
    line |= {"reason": "trained", "training_snapshots": SNAPSHOTS, "git_commit": "c" * 40, "at": to_datetime(now - DAY)}
    with recorded.control.begin() as connection:
        connection.execute(insert(model_events), [line])
    return record


def test_a_prediction_leads_to_the_messages_that_moved_it(recorded: Runtime, answered: PredictionRecord) -> None:
    found = trace(recorded, answered.prediction_id)
    assert found.prediction == answered
    assert (found.recipe, found.git_commit, found.training_snapshots) == ("logistic", "c" * 40, SNAPSHOTS)

    values = {value.column: value for value in found.values}
    assert values.keys() == answered.joined_values.keys()
    incidents, loaded = values["hub_activity_v1__incidents"], values["hub_activity_v1__loaded"]
    assert (incidents.value, incidents.revision, incidents.source) == (2, 3, table("gold.windows_live"))
    assert incidents.event_at == answered.joined_event_at["hub_activity_v1"]
    assert incidents.available_at == answered.joined_available_at["hub_activity_v1"]
    assert [reading.scan.event_id for reading in incidents.readings] == ["first", "' or hub_id = 3 --"], "the ones that were counted, and no other"
    assert [reading.scan.event_id for reading in loaded.readings] == ["load"]
    assert [reading.position for reading in incidents.readings] == [Position(SCANS, HUB, 1), Position(SCANS, HUB, 4)]

    for reading in (*incidents.readings, *loaded.readings):
        read = decoder().decode(Message(reading.position, answered.requested_at, None, reading.payload, {}))
        assert isinstance(read, Accepted)
        assert read.scan == reading.scan, "the bytes say the same as the table"

    rate = values["courier_history_v1__late_rate_28d"]
    assert (rate.value, rate.event_at, rate.available_at, rate.revision, rate.readings) == (None, None, None, None, ())
    assert rate.source == table("gold.courier_daily")


def test_an_answer_without_a_model_has_nothing_behind(recorded: Runtime, answered: PredictionRecord) -> None:
    nothing: dict[str, Any] = {
        "feature_service": None,
        "model_version": None,
        "model_sha256": None,
        "vector": (),
        "joined_values": {},
        "decision": Decision.FALLBACK,
    }
    another = _record(answered.requested_at, prediction_id="22222222-2222-5222-8222-222222222222", joined_event_at={}, joined_available_at={}, **nothing)
    recorded.lake.append("gold.predictions", records_table([another]))
    found = trace(recorded, another.prediction_id)
    assert (found.prediction, found.recipe, found.training_snapshots, found.values) == (another, None, {}, ())


@pytest.mark.parametrize("name", ["33333333-3333-5333-8333-333333333333", "nobody", "' or 1 = 1 --"])
def test_only_a_prediction_that_exists_can_be_followed(recorded: Runtime, answered: PredictionRecord, name: str) -> None:
    with pytest.raises(ConfigurationError, match="prediction"):
        trace(recorded, name)
