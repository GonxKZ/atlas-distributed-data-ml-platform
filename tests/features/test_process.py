"""One publisher for the whole platform: it takes the states online and the answers to the lake."""

from __future__ import annotations

from typing import Any

import pyarrow as pa
import pytest
from sqlalchemy import delete, insert, select, update

import atlas.features.api as features_api
from atlas.core.clock import DAY, HOUR, MINUTE, ManualClock, to_datetime
from atlas.core.control import lineage_events, prediction_outbox, task_runs
from atlas.core.errors import ConflictError, LockedError
from atlas.core.ports import ByContent, Numbered
from atlas.core.predictions import Decision, PredictionRecord
from atlas.features.api import open_publisher, views
from atlas.lake.api import PUBLISHED, migrate
from atlas.lake.local import LocalLake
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


def _in_the_outbox(runtime: Runtime) -> list[str]:
    with runtime.control.connect() as connection:
        return sorted(connection.scalars(select(prediction_outbox.c.prediction_id)))


def test_the_outbox_forgets_after_seven_days_what_is_already_in_the_lake(runtime: Runtime, clock: ManualClock) -> None:
    _leave(runtime, _answer(runtime, "old"))
    with open_publisher(runtime) as publisher:
        publisher.run_once()
    _leave(runtime, _answer(runtime, "left waiting"))
    clock.advance_to(clock.now() + 7 * DAY + 1)
    with open_publisher(runtime) as another:
        assert another.run_once().predictions == 1, "nobody had taken it to the lake, so its age does not matter"
        assert _in_the_outbox(runtime) == ["left waiting"], "the last batch stays, and the next number follows from it"
        _leave(runtime, _answer(runtime, "new"))
        assert another.run_once().predictions == 1
    assert _in_the_outbox(runtime) == ["new"]
    assert _delivered(runtime) == ["left waiting", "new", "old"]


def test_no_answer_is_lost_after_a_week_without_requests(runtime: Runtime, clock: ManualClock) -> None:
    with open_publisher(runtime) as publisher:
        for name in "abc":
            _leave(runtime, _answer(runtime, name))
            publisher.run_once()
    clock.advance_to(clock.now() + 8 * DAY)
    with open_publisher(runtime) as another:
        another.run_once()
        for name in "defg":
            _leave(runtime, _answer(runtime, name))
            assert another.run_once().predictions == 1, name
    assert _delivered(runtime) == list("abcdefg")


def test_no_answer_is_lost_after_a_week_without_a_publisher(runtime: Runtime, clock: ManualClock) -> None:
    _leave(runtime, _answer(runtime, "a"))
    clock.advance_to(clock.now() + 8 * DAY)
    with open_publisher(runtime) as publisher:
        assert publisher.run_once().predictions == 1
        _leave(runtime, _answer(runtime, "b"))
        assert publisher.run_once().predictions == 1
    assert _delivered(runtime) == ["a", "b"]


def test_an_outbox_that_is_older_than_the_lake_is_an_error_until_somebody_looks(runtime: Runtime) -> None:
    """Somebody put back an old copy of ``control``, whose next number is one that the lake already has."""
    with open_publisher(runtime) as publisher:
        _leave(runtime, _answer(runtime, "a"))
        publisher.run_once()
        with runtime.control.begin() as connection:
            connection.execute(delete(prediction_outbox))
        _leave(runtime, _answer(runtime, "b"))
        for _again in range(2):
            with pytest.raises(ConflictError, match="1 of the 1 answers of batch 1"):
                publisher.run_once()
    with open_publisher(runtime) as another, pytest.raises(ConflictError, match="batch 1"):
        another.run_once()
    assert (_in_the_outbox(runtime), _delivered(runtime)) == (["b"], ["a"])


def test_a_batch_that_entered_without_an_answer_is_not_an_error(runtime: Runtime, monkeypatch: pytest.MonkeyPatch) -> None:
    """The lake looks again before it repeats a commit, finds its own batch, and says that it was already there."""
    entered = LocalLake.append_once

    def without_an_answer(self: LocalLake, name: str, rows: pa.Table, batch: Numbered | ByContent) -> bool:
        return entered(self, name, rows, batch) and entered(self, name, rows, batch)

    monkeypatch.setattr(LocalLake, "append_once", without_an_answer)
    _leave(runtime, _answer(runtime, "a"), _answer(runtime, "b"))
    with open_publisher(runtime) as publisher:
        publisher.run_once()
        _leave(runtime, _answer(runtime, "c"))
        publisher.run_once()
    assert _delivered(runtime) == ["a", "b", "c"]


def test_an_answer_that_does_not_fit_in_the_lake_is_set_aside_and_the_others_go_on(runtime: Runtime, clock: ManualClock) -> None:
    large, broken = _answer(runtime, "large"), _answer(runtime, "broken")
    large["row"] |= {"courier_id": 3_000_000_000}
    broken["row"] |= {"score": "high"}
    _leave(runtime, _answer(runtime, "a"), large, broken, _answer(runtime, "b"))
    with open_publisher(runtime) as publisher:
        assert publisher.run_once().predictions == 2
        clock.advance_to(clock.now() + 8 * DAY)
        for name in ("c", "d"):
            _leave(runtime, _answer(runtime, name))
            assert publisher.run_once().predictions == 1
    assert _delivered(runtime) == ["a", "b", "c", "d"]
    with runtime.control.connect() as connection:
        reasons = {row.prediction_id: row.refused for row in connection.execute(select(prediction_outbox)) if row.refused}
        details = connection.scalars(select(task_runs.c.detail).where(task_runs.c.task == "features.predictions").order_by(task_runs.c.id)).all()
    assert reasons.keys() == {"large", "broken"}, "they wait for whoever has to look at them, however long it takes"
    assert "3000000000" in reasons["large"]
    assert "score" in reasons["broken"]
    assert [detail and detail["refused"] for detail in details] == [2, None, None]


def test_a_batch_in_which_nothing_fits_stops_nobody(runtime: Runtime) -> None:
    wrong = _answer(runtime, "wrong")
    wrong["row"] |= {"hub_id": 3_000_000_000}
    _leave(runtime, wrong)
    with open_publisher(runtime) as publisher:
        assert publisher.run_once().predictions == 0
        _leave(runtime, _answer(runtime, "a"))
        assert publisher.run_once().predictions == 1
    with open_publisher(runtime) as another:
        assert another.run_once().predictions == 0
    assert _delivered(runtime) == ["a"]


def test_an_answer_of_a_service_that_was_taken_away_still_reaches_the_lake(runtime: Runtime) -> None:
    old = _answer(runtime, "old")
    old["row"] |= {"feature_service": "late_delivery_v0"}
    _leave(runtime, old)
    with open_publisher(runtime) as publisher:
        assert publisher.run_once().predictions == 1
    assert _delivered(runtime) == ["old"]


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
