"""One publisher for the whole platform: it takes the states online and the answers to the lake."""

from __future__ import annotations

from typing import Any

import pytest
from sqlalchemy import func, insert, select, update

import atlas.features.api as features_api
from atlas.core.clock import DAY, HOUR, MINUTE, ManualClock, to_datetime
from atlas.core.control import lineage_events, prediction_outbox, task_runs
from atlas.core.errors import LockedError
from atlas.core.predictions import Decision, PredictionRecord
from atlas.features.api import open_publisher, views
from atlas.lake.api import PUBLISHED, migrate
from atlas.modules import Features, PublishReport
from atlas.runtime import Runtime
from tests.tables import SPECS, put

_: Features = features_api


@pytest.fixture(autouse=True)
def tables(runtime: Runtime) -> None:
    migrate(runtime)


def _windows(runtime: Runtime, *incidents: int) -> None:
    now = runtime.clock.now()
    rows = [
        {"hub_id": hub, "window_start": to_datetime(now - HOUR), "window_end": to_datetime(now), "events": count, "incidents": count, "loaded": 0}
        for hub, count in enumerate(incidents, 1)
    ]
    put(runtime.lake, SPECS["gold.windows_live"], rows)


def _answer(runtime: Runtime, name: str, *, version: int | None = 1) -> dict[str, Any]:
    record = PredictionRecord(
        prediction_id=name,
        request_id=f"request {name}",
        parcel_id="P1",
        hub_id=1,
        courier_id=1,
        zone_id=1,
        requested_at=runtime.clock.now(),
        feature_service="late_delivery_v1",
        model_name="late_delivery",
        model_version=version,
        model_sha256=None,
        request_inputs={},
        joined_values={"hub_activity_v1__incidents": 2.0},
        joined_event_at={"hub_activity_v1": None},
        joined_available_at={"hub_activity_v1": None},
        vector=(1.0, None),
        score=0.5,
        decision=Decision.KEEP,
        shadow_of=None,
        latency_ms=1.0,
        service_version="test",
    )
    line = {"prediction_id": name, "request_id": record.request_id, "shadow": False, "row": record.model_dump(mode="json")}
    return {**line, "at": to_datetime(runtime.clock.now())}


def _leave(runtime: Runtime, *lines: dict[str, Any]) -> None:
    with runtime.control.begin() as connection:
        connection.execute(insert(prediction_outbox), list(lines))


def _delivered(runtime: Runtime) -> list[str]:
    return sorted(str(name) for name in runtime.lake.read("gold.predictions")["prediction_id"].to_pylist())


def test_there_is_only_one(runtime: Runtime) -> None:
    with open_publisher(runtime), pytest.raises(LockedError), open_publisher(runtime):
        pass
    with open_publisher(runtime):
        """The first one let go of the lock."""


def test_it_publishes_what_changed_in_every_view(runtime: Runtime, clock: ManualClock) -> None:
    activity = views()["hub_activity_v1"]
    rates = [{"courier_id": 7, "event_at": to_datetime(clock.now()), "late_rate_28d": 0.25, "deliveries_28d": 4}]
    _windows(runtime, 3, 0)
    with open_publisher(runtime) as publisher:
        assert publisher.run_once() == PublishReport({"hub_activity_v1": 2, "courier_history_v1": 0}, 0), "no night has passed yet"
        clock.advance_to(clock.now() + MINUTE)
        snapshot = put(runtime.lake, SPECS["gold.courier_daily"], rates)
        assert publisher.run_once() == PublishReport({"hub_activity_v1": 0, "courier_history_v1": 0}, 0), "the rates are not published yet"
        runtime.lake.tag("gold.courier_daily", PUBLISHED, snapshot)
        assert publisher.run_once() == PublishReport({"hub_activity_v1": 0, "courier_history_v1": 1}, 0)
        assert publisher.run_once() == PublishReport({"hub_activity_v1": 0, "courier_history_v1": 0}, 0)
    state = runtime.online.read(activity, [1])[1]
    assert state is not None
    assert (state.values, state.available_at) == ((3.0, 0.0), clock.now() - MINUTE)
    with runtime.control.connect() as connection:
        steps = connection.execute(select(task_runs.c.task, task_runs.c.rows).where(task_runs.c.task.like("features.%"))).all()
    assert [tuple(line) for line in steps] == [("features.publish.hub_activity_v1", 2), ("features.publish.courier_history_v1", 1)]


def test_every_answer_reaches_the_lake_once(runtime: Runtime) -> None:
    _leave(runtime, _answer(runtime, "a"), _answer(runtime, "b"))
    with open_publisher(runtime) as publisher:
        assert publisher.run_once().predictions == 2
        assert publisher.run_once().predictions == 0
        _leave(runtime, _answer(runtime, "c"))
        assert publisher.run_once().predictions == 1
    with open_publisher(runtime) as another:
        assert another.run_once().predictions == 0
    assert _delivered(runtime) == ["a", "b", "c"]


def test_a_batch_that_somebody_numbered_and_did_not_deliver_goes_first(runtime: Runtime) -> None:
    """The publisher died after numbering. Afterwards an answer with a lower number confirmed."""
    _leave(runtime, _answer(runtime, "a") | {"sequence": 2})
    with runtime.control.begin() as connection:
        connection.execute(update(prediction_outbox).values(batch=1))
    _leave(runtime, _answer(runtime, "earlier") | {"sequence": 1})
    with open_publisher(runtime) as publisher:
        assert publisher.run_once().predictions == 2
    assert _delivered(runtime) == ["a", "earlier"]
    with runtime.control.connect() as connection:
        batches = {row.prediction_id: row.batch for row in connection.execute(select(prediction_outbox))}
    assert batches == {"a": 1, "earlier": 2}


def test_the_outbox_forgets_after_seven_days_what_is_already_in_the_lake(runtime: Runtime, clock: ManualClock) -> None:
    _leave(runtime, _answer(runtime, "old"))
    with open_publisher(runtime) as publisher:
        publisher.run_once()
        clock.advance_to(clock.now() + 7 * DAY + 1)
        _leave(runtime, _answer(runtime, "new"))
        publisher.run_once()
    with runtime.control.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(prediction_outbox)) == 1
    assert _delivered(runtime) == ["new", "old"]


def test_the_lineage_of_an_answer_names_its_model_and_its_features(runtime: Runtime) -> None:
    _leave(runtime, _answer(runtime, "a", version=3), _answer(runtime, "b", version=None))
    with open_publisher(runtime) as publisher:
        publisher.run_once()
    with runtime.control.connect() as connection:
        events = connection.execute(select(lineage_events.c.event).where(lineage_events.c.job == "features.predictions")).scalars().all()
    done = events[-1]
    read = {(item["namespace"], item["name"]) for item in done["inputs"]}
    assert read == {
        ("mlflow://atlas", "models/late_delivery"),
        ("control://atlas", "decision_costs"),
        ("control://atlas", "hub_rates"),
        ("feast://atlas", "hub_activity_v1"),
        ("feast://atlas", "courier_history_v1"),
    }
    assert [item["name"] for item in done["outputs"]] == ["gold.predictions"]
