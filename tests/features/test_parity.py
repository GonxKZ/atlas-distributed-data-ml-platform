"""What was served against what the log says. Every difference has a class, because each one has another culprit."""

from __future__ import annotations

from typing import Any

import pytest
from sqlalchemy import select

from atlas.core.clock import DAY, HOUR, MINUTE, SECOND, Micros, to_datetime, utc_day
from atlas.core.control import parity_daily
from atlas.core.predictions import Decision, PredictionRecord, records_table
from atlas.core.tables import feature_log
from atlas.features.api import check_parity, views
from atlas.features.parity import SAMPLE, in_sample
from atlas.runtime import Runtime
from tests.tables import SPECS, put

pytestmark = pytest.mark.usefixtures("recorded")

ACTIVITY, HISTORY = (views()[name] for name in ("hub_activity_v1", "courier_history_v1"))
CLASSES = ("equal", "race", "stale_online", "missing_online", "extra_online", "value_differs")


def _sampled(number: int) -> str:
    return [name for name in (f"P{candidate}" for candidate in range(1000)) if in_sample(name)][number]


def _log(runtime: Runtime, *states: tuple[int, Micros, float]) -> None:
    """States of a hub: key, since when they can be read and how many incidents they count."""
    rows = [
        {"key": key, "event_at": to_datetime(at - MINUTE), "revision": 0, "available_at": to_datetime(at), "incidents": count, "loaded": 1.0}
        for key, at, count in states
    ]
    put(runtime.lake, feature_log(ACTIVITY.name, ACTIVITY.features), rows)
    runtime.lake.ensure(feature_log(HISTORY.name, HISTORY.features))


def _served(name: str, parcel: str, at: Micros, stamp: Micros | None, incidents: float | None, *, hub: int = 1, decision: Decision = Decision.KEEP) -> Any:
    answered = decision is not Decision.FALLBACK
    return PredictionRecord(
        prediction_id=name,
        request_id=name,
        parcel_id=parcel,
        hub_id=hub,
        courier_id=1,
        zone_id=1,
        requested_at=at,
        feature_service="late_delivery_v1" if answered else None,
        model_name="late_delivery",
        model_version=1 if answered else None,
        model_sha256=None,
        request_inputs={},
        joined_values={
            ACTIVITY.column("incidents"): incidents,
            ACTIVITY.column("loaded"): None if stamp is None else 1.0,
            HISTORY.column("late_rate_28d"): None,
        }
        if answered
        else {},
        joined_event_at={ACTIVITY.name: stamp and stamp - MINUTE, HISTORY.name: None} if answered else {},
        joined_available_at={ACTIVITY.name: stamp, HISTORY.name: None} if answered else {},
        vector=(),
        score=0.5,
        decision=decision,
        shadow_of=None,
        latency_ms=1.0,
        service_version="test",
    )


def _record(runtime: Runtime, *records: PredictionRecord) -> None:
    runtime.lake.ensure(SPECS["gold.predictions"])
    runtime.lake.append("gold.predictions", records_table(records))


def test_a_fifth_of_the_parcels_is_compared_whole() -> None:
    chosen = [in_sample(f"P{number}") for number in range(10_000)]
    assert abs(sum(chosen) / len(chosen) - SAMPLE) < 0.02
    assert chosen == [in_sample(f"P{number}") for number in range(10_000)]


def test_each_difference_falls_in_its_class(runtime: Runtime) -> None:
    now = runtime.clock.now()
    noon, day = now - 12 * HOUR, utc_day(now - DAY)
    parcel = _sampled(0)
    old, new = noon - 10 * MINUTE, noon - 3 * SECOND
    _log(runtime, (1, old, 1.0), (1, new, 2.0), (2, old, 3.0))
    cases = {
        "equal": _served("same", parcel, noon, new, 2.0),
        "race": _served("crossed", parcel, noon, old, 1.0),
        "stale_online": _served("stopped", parcel, noon + MINUTE, old, 1.0),
        "missing_online": _served("empty", parcel, noon, None, None),
        "extra_online": _served("unlogged", parcel, noon, new, 2.0, hub=9),
        "value_differs": _served("by hand", parcel, noon, new, 7.0),
    }
    _record(runtime, *cases.values())
    report = check_parity(runtime, day)
    # Besides ``incidents``, each prediction compares ``loaded``, which only differs when there is no state in one of the
    # two sides, and the rate of the courier, which is empty in both.
    assert report.compared == 3 * len(cases)
    assert dict(report.by_class) == {"equal": 1 + 4 + 6, "race": 1, "stale_online": 1, "missing_online": 2, "extra_online": 2, "value_differs": 1}
    assert report.differences == 6
    with runtime.control.connect() as connection:
        rows = {row["feature"]: row for row in connection.execute(select(parity_daily)).mappings()}
    assert rows.keys() == {*(ACTIVITY.column(name) for name in ACTIVITY.features), HISTORY.column("late_rate_28d")}
    assert {name: rows[ACTIVITY.column("incidents")][name] for name in CLASSES} == dict.fromkeys(CLASSES, 1)
    assert rows[HISTORY.column("late_rate_28d")]["equal"] == rows[HISTORY.column("late_rate_28d")]["compared"] == 6


def test_a_publication_that_entered_between_the_stamp_and_the_reading_is_a_race_too(runtime: Runtime) -> None:
    now = runtime.clock.now()
    noon = now - 12 * HOUR
    _log(runtime, (1, noon - HOUR, 1.0), (1, noon + 1000, 2.0))
    _record(runtime, _served("crossed", _sampled(0), noon, noon + 1000, 2.0))
    assert check_parity(runtime, utc_day(now - DAY)).by_class["race"] == 1


def test_only_the_sample_of_that_day_with_an_answer_of_a_model_counts(runtime: Runtime) -> None:
    now = runtime.clock.now()
    noon, day = now - 12 * HOUR, utc_day(now - DAY)
    _log(runtime, (1, noon - HOUR, 1.0))
    outside = next(name for name in (f"P{number}" for number in range(100)) if not in_sample(name))
    _record(
        runtime,
        _served("counts", _sampled(0), noon, noon - HOUR, 1.0),
        _served("other parcel", outside, noon, None, None),
        _served("other day", _sampled(1), noon - DAY, None, None),
        _served("no model", _sampled(2), noon, None, None, decision=Decision.FALLBACK),
    )
    report = check_parity(runtime, day)
    assert (report.compared, report.differences) == (3, 0)
    assert check_parity(runtime, day) == report, "the same day twice"
    with runtime.control.connect() as connection:
        assert len(connection.execute(select(parity_daily)).all()) == 3


def test_a_day_without_predictions_says_that_nothing_was_compared(runtime: Runtime) -> None:
    _log(runtime)
    runtime.lake.ensure(SPECS["gold.predictions"])
    report = check_parity(runtime, utc_day(runtime.clock.now() - DAY))
    assert (report.compared, report.differences) == (0, 0)


def test_rounding_is_not_a_difference(runtime: Runtime) -> None:
    now = runtime.clock.now()
    noon = now - 12 * HOUR
    _log(runtime, (1, noon - HOUR, 0.1 + 0.2))
    _record(runtime, _served("rounded", _sampled(0), noon, noon - HOUR, 0.3))
    assert check_parity(runtime, utc_day(now - DAY)).differences == 0
