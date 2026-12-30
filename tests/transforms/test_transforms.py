"""The rules of Silver and Gold, each one seen in a parcel, and what stops a publication."""

from __future__ import annotations

from collections import Counter
from datetime import timedelta
from typing import Any

import pytest
from sqlalchemy import select

import atlas.transforms.api as transforms_api
from atlas.core.checks import CheckResult, Dimension, save_checks
from atlas.core.clock import DAY, HOUR, to_datetime, utc_day
from atlas.core.control import check_results, decision_costs, hub_rates, lineage_events, task_runs
from atlas.core.errors import RefusedError
from atlas.core.predictions import Decision, records_table
from atlas.core.tables import BUILT_TABLES, training_table
from atlas.lake.api import PUBLISHED
from atlas.modules import Stage, TransformReport, Transforms
from atlas.runtime import Runtime
from atlas.transforms.api import publish_gold, transform
from tests.tables import landing_of, put

from .conftest import ASKED_WRONG, PARCELS, STRANGE, VIEWS, Bench, Night, Parcel, States, night

_: Transforms = transforms_api

FACTS = {"silver.parcel_scans", "silver.orders", "silver.rates", "silver.deliveries", "gold.courier_daily", "gold.prediction_requests", "gold.labels"}
TRAINING = {"gold.hub_activity_v1_states", "gold.courier_history_v1_states", "gold.training_set"}


def _rows(runtime: Runtime, name: str, key: str) -> dict[Any, dict[str, Any]]:
    rows = runtime.lake.read(name, at=PUBLISHED).to_pylist()
    assert len({row[key] for row in rows}) == len(rows), f"{key} is not unique in {name}"
    return {row[key]: row for row in rows}


def test_the_facts_of_a_night(bench: Bench) -> None:
    report = night(bench)
    runtime = bench.runtime
    assert set(report.tables) == FACTS

    # A reading that arrives by several ways is one reading, and keeps the first time that somebody could read it.
    scans = _rows(runtime, "silver.parcel_scans", "event_id")
    assert len(scans) == 2 * len(PARCELS) - 1
    assert (scans["loaded late"]["origin"], scans["loaded late"]["kafka_time"]) == ("stream", bench.at(98))
    assert scans["loaded on-time"]["origin"] == "history"
    assert scans["loaded on-time"]["courier_id"] == 1

    # Every version of an order stays, and only one is the current one.
    orders = runtime.lake.read("silver.orders", at=PUBLISHED).to_pylist()
    versions = [(row["parcel_id"], row["distance_km"]) for row in orders if row["is_current"]]
    assert len(versions) == len({name for name, _ in versions}) == len(PARCELS)
    assert dict(versions)["corrected-after-loading"] == 7.0
    assert len(orders) == len(PARCELS) + 2

    # A delivery has no result until its last reading arrives.
    deliveries = _rows(runtime, "silver.deliveries", "parcel_id")
    assert {name: row["is_late"] for name, row in deliveries.items() if name in {"on-time", "late", "never-delivered"}} == {
        "on-time": False,
        "late": True,
        "never-delivered": None,
    }
    assert deliveries["known-too-late"]["known_at"] == bench.at(20)

    # The request that somebody made counts, and if nobody did, what was known when the parcel was loaded.
    requests = {row["parcel_id"]: row for row in _rows(runtime, "gold.prediction_requests", "request_id").values()}
    assert requests.keys() == {parcel.name for parcel in PARCELS} - {"only-known-later"}
    assert requests["corrected-after-loading"]["distance_km"] == 5.0
    assert requests["corrected-before-loading"]["distance_km"] == 7.0
    asked = requests["reassigned"]
    assert (asked["request_id"], asked["distance_km"], asked["decision"]) == ("request reassigned", 4.25, "reassign")
    assert asked["promised_at"] == bench.at(99 - 8)
    assert requests["on-time"]["decision"] is None
    left_out = next(check for check in report.checks if check.check == "requests_without_order")
    assert (left_out.passed, left_out.blocking, left_out.observed) == (False, False, 1)

    # A label closes 72 hours after the request, with what is known then.
    labels = _rows(runtime, "gold.labels", "parcel_id")
    assert "label-still-open" not in labels
    assert {name: (row["is_late"], row["weight"]) for name, row in labels.items()} == {
        "on-time": (False, 1.0),
        "late": (True, 1.0),
        "corrected-after-loading": (False, 1.0),
        "corrected-before-loading": (False, 1.0),
        "known-too-late": (True, 1.0),
        "never-delivered": (True, 1.0),
        "reassigned": (False, 0.0),
        "left-alone": (True, 10.0),
    }
    assert labels["late"]["closed_at"] == bench.at(98 - 72)


def test_no_strange_row_stops_a_night_or_changes_a_closed_label(strange: tuple[Bench, TransformReport]) -> None:
    bench, report = strange
    runtime = bench.runtime
    counted = {check.check: check.observed for check in report.checks if not check.passed}
    assert counted == {
        "deliveries_without_a_date": 2,
        "requests_that_nobody_can_use": len(ASKED_WRONG) + 1,
        "requests_without_order": len(ASKED_WRONG) + 1 + 3,
    }, "what stays out is counted, and stops nobody"

    # A delivery from before its loading is a clock that was wrong: it is known that the parcel was delivered, and not when.
    deliveries = _rows(runtime, "silver.deliveries", "parcel_id")
    slow = [deliveries[name] for name in ("slow-clock", "slow-clock-known-too-late")]
    assert [(row["delivered_at"], row["is_late"], row["known_at"]) for row in slow] == [(None, None, bench.at(94)), (None, None, bench.at(10))]

    # Of two readings of the same thing counts the one that arrived first. The other one can come when the label is closed.
    twice = deliveries["delivered-twice"], deliveries["loaded-twice"]
    assert (twice[0]["delivered_at"], twice[0]["known_at"], twice[1]["loaded_at"]) == (bench.at(94), bench.at(94), bench.at(97))
    labels = _rows(runtime, "gold.labels", "parcel_id")
    found = {parcel.name: labels[parcel.name]["is_late"] for parcel in STRANGE if parcel.name in labels}
    assert found == {"slow-clock-known-too-late": True, "delivered-twice": False, "loaded-twice": False, "promise-corrected-too-late": False}
    assert labels["loaded-twice"]["closed_at"] == bench.at(97 - 72)
    assert deliveries["promise-corrected-too-late"]["is_late"] is True, "whoever asks today gets the promise of today"

    # What no model can use stays out, and its parcel does not come back as one that nobody asked for.
    requests = {row["parcel_id"] for row in _rows(runtime, "gold.prediction_requests", "request_id").values()}
    usual = {parcel.name for parcel in PARCELS} - {"only-known-later"}
    assert requests == usual | {parcel.name for parcel in STRANGE} - {"loaded-in-1970", "promised-for-the-year-9000"}
    assert not {*ASKED_WRONG, "with-the-id-of-another"} & labels.keys()

    # A single reading of 1970 would be a row for each courier and each midnight since then.
    midnights = Counter(row["event_at"] for row in runtime.lake.read("gold.courier_daily", at=PUBLISHED).to_pylist())
    assert midnights == {bench.at(24): 4, bench.at(0): 4}


def test_the_rate_of_a_courier_counts_each_label_by_its_weight(done: Night) -> None:
    bench = done.bench
    rows = bench.runtime.lake.read("gold.courier_daily", at=PUBLISHED).to_pylist()
    last = {row["courier_id"]: row for row in rows if row["event_at"] == to_datetime(bench.until)}
    # Weighted: 2 late of 5 for the first courier, 1 of 1 for the second and 10 of 10 for the third.
    general = 13 / 16
    assert last[1]["late_rate_28d"] == pytest.approx((2 + 20 * general) / (5 + 20))
    assert last[2]["late_rate_28d"] == pytest.approx((1 + 20 * general) / (1 + 20))
    assert last[3]["late_rate_28d"] == pytest.approx((10 + 20 * general) / (10 + 20))
    assert [last[courier]["deliveries_28d"] for courier in (1, 2, 3)] == [5, 1, 1], "the reassigned parcel does not count"
    assert {row["event_at"] for row in rows} == {bench.at(24), bench.at(0)}, "before the first label that closed there is nothing to tell"


def test_the_training_set_only_has_what_could_be_read(done: Night) -> None:
    assert set(done.training.tables) == TRAINING
    rows = _rows(done.bench.runtime, "gold.training_set", "request_id")
    assert {row["parcel_id"] for row in rows.values()} == {parcel.name for parcel in PARCELS} - {"only-known-later", "label-still-open", "reassigned"}
    keys = {view.name: view.entity.value for view in VIEWS.values()}
    for row in rows.values():
        asked = round(row["requested_at"].timestamp() * 1e6)
        for name, found in done.states.items():
            visible = [state for state in found if state[0] == row[keys[name]] and state[2] <= asked]
            key, event_at, available_at, value = max(visible, key=lambda state: state[1])
            assert (row[f"{name}__event_at"], row[f"{name}__available_at"]) == (to_datetime(event_at), to_datetime(available_at)), key
            assert {row[f"{name}__{feature}"] for feature in VIEWS[name].features} == {value}


def test_the_tables_have_the_columns_that_everybody_expects(done: Night) -> None:
    lake = done.bench.runtime.lake
    expected = {spec.name: spec for spec in BUILT_TABLES if spec.name in FACTS}
    expected["gold.training_set"] = training_table({name: view.features for name, view in sorted(VIEWS.items())})
    for name, spec in expected.items():
        found = lake.read(name, at=PUBLISHED).schema
        assert {field.name: str(field.type) for field in found} == {field.name: str(field.type) for field in spec.schema}, name
        policy = lake.policy(name)
        assert policy is not None
        assert policy.writer == "dbt"


def test_the_same_night_twice_leaves_the_same_tables(bench: Bench, states: States) -> None:
    def everything() -> dict[str, list[str]]:
        return {name: sorted(map(str, bench.runtime.lake.read(name, at=PUBLISHED).to_pylist())) for name in sorted(FACTS | TRAINING)}

    night(bench)
    night(bench, Stage.TRAINING)
    before = everything()
    night(bench)
    night(bench, Stage.TRAINING)
    assert everything() == before


def test_the_costs_and_the_rates_in_force_reach_the_service(done: Night) -> None:
    with done.bench.runtime.control.connect() as connection:
        costs = connection.execute(select(decision_costs)).mappings().one()
        rates = {row.hub_id: row.late_rate for row in connection.execute(select(hub_rates))}
    assert (costs["parcel_type"], costs["late_penalty"], costs["reassign_cost"]) == ("small", 9.0, 3.0), "the list that started two days ago"
    assert rates == {1: pytest.approx(1.0), 2: pytest.approx(12 / 15)}


def test_a_red_check_leaves_gold_as_it_was(bench: Bench) -> None:
    runtime, day = bench.runtime, utc_day(bench.until - 1)
    night(bench)
    before = {name: runtime.lake.head(name, PUBLISHED) for name in FACTS}
    # Twice the same version of an order, with another distance: the key is not unique any more.
    put(runtime.lake, landing_of("orders"), [bench.order(PARCELS[0], 105, 6.0, 500)])
    report = transform(runtime, Stage.FACTS, day)
    red = [check for check in report.checks if check.blocking and not check.passed]
    assert [(check.dimension, check.dataset, check.observed) for check in red] == [(Dimension.UNIQUENESS, "silver.orders", 1)]
    assert "silver.deliveries" not in report.tables, "nothing is built on top of a wrong table"
    with pytest.raises(RefusedError, match=red[0].check):
        publish_gold(runtime, Stage.FACTS, day)
    assert {name: runtime.lake.head(name, PUBLISHED) for name in FACTS} == before
    runtime.lake.replace("bronze.orders", runtime.lake.read("bronze.orders", where="_row <> 500"))
    night(bench)


def test_a_type_of_parcel_without_a_price_stops_the_night(bench: Bench) -> None:
    """The request is good, and what fails is the price list. Leaving it out like an odd one would hide that."""
    answer = bench.prediction(Parcel("pallet", loaded=98), Decision.KEEP)
    asked = answer.model_copy(update={"request_inputs": {**answer.request_inputs, "parcel_type": "pallet"}})
    bench.runtime.lake.append("gold.predictions", records_table([asked]))
    report = transform(bench.runtime, Stage.FACTS, utc_day(bench.until - 1))
    red = [(check.dimension, check.dataset) for check in report.checks if check.blocking and not check.passed]
    assert red == [(Dimension.INTEGRITY, "gold.prediction_requests")]


def test_a_red_check_of_another_module_stops_it_too(bench: Bench) -> None:
    day = utc_day(bench.until - 1)
    transform(bench.runtime, Stage.FACTS, day)
    gap = CheckResult("stream.positions", Dimension.COMPLETENESS, "bronze.events", False, True, "offsets 7 to 9 are missing")
    save_checks(bench.runtime.control, [gap], bench.until)
    with pytest.raises(RefusedError, match="offsets 7 to 9"):
        publish_gold(bench.runtime, Stage.FACTS, day)


def test_only_the_day_that_was_transformed_can_be_published(bench: Bench) -> None:
    day = utc_day(bench.until - 1)
    with pytest.raises(RefusedError, match="transform"):
        publish_gold(bench.runtime, Stage.FACTS, day)
    transform(bench.runtime, Stage.FACTS, day)
    with pytest.raises(RefusedError, match=str(day + timedelta(days=1))):
        publish_gold(bench.runtime, Stage.FACTS, day + timedelta(days=1))


def test_what_arrived_after_the_day_does_not_enter(bench: Bench) -> None:
    day = utc_day(bench.until - 2 * DAY - HOUR)
    report = transform(bench.runtime, Stage.FACTS, day)
    publish_gold(bench.runtime, Stage.FACTS, day)
    assert report.day == day
    scans = _rows(bench.runtime, "silver.parcel_scans", "event_id")
    assert "delivered known-too-late" not in scans
    assert "loaded known-too-late" in scans


def test_each_model_says_what_it_read_and_each_check_is_kept(done: Night) -> None:
    with done.bench.runtime.control.connect() as connection:
        events = connection.execute(select(lineage_events.c.job, lineage_events.c.event)).all()
        checks = connection.scalars(select(check_results.c.check)).all()
        steps = connection.scalars(select(task_runs.c.task)).all()
    models = {job: event for job, event in events if job.startswith("dbt.") and event["eventType"] == "COMPLETE"}
    assert {job.removeprefix("dbt.") for job in models} == FACTS | TRAINING
    inputs = {dataset["name"] for dataset in models["dbt.silver.parcel_scans"]["inputs"]}
    assert inputs == {"staging.parcel_scans", "silver.late", "bronze.scan_history"}
    assert all(dataset["facets"]["version"]["datasetVersion"] for dataset in models["dbt.silver.parcel_scans"]["inputs"])
    assert len(checks) == len(done.facts.checks) + len(done.training.checks) > 20
    assert {"transforms.facts", "transforms.publish.facts"} <= set(steps)
