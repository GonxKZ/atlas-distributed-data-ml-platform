"""A lake made by hand in which every rule of the transformations has a parcel of its own."""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import pytest

from atlas.core.clock import DAY, HOUR, ManualClock, Micros, to_datetime, utc_day
from atlas.core.predictions import Decision, PredictionRecord, records_table
from atlas.core.settings import Paths, Profile
from atlas.core.tables import feature_history, feature_log
from atlas.features.api import views
from atlas.lake.api import migrate
from atlas.modules import Stage, TransformReport
from atlas.runtime import Runtime, open_runtime
from atlas.transforms.api import publish_gold, transform
from tests.conftest import MIDNIGHT
from tests.tables import OLD_NAMES, SPECS, landing_of, put

VIEWS = views()


@dataclass(frozen=True, slots=True)
class Parcel:
    """Instants in hours before the midnight that closes the day."""

    name: str
    loaded: float
    delivered: float | None = None
    uploaded: float | None = None
    """When the delivery was known. At once if it is not given."""
    corrected: float | None = None
    ordered: float | None = None
    decision: Decision | None = None
    courier: int = 1


PARCELS = (
    Parcel("on-time", loaded=98, delivered=94),
    Parcel("late", loaded=98, delivered=80),
    Parcel("corrected-after-loading", loaded=97, delivered=93, corrected=96),
    Parcel("corrected-before-loading", loaded=97, delivered=93, corrected=99),
    Parcel("only-known-later", loaded=97, delivered=93, ordered=90),
    Parcel("known-too-late", loaded=100, delivered=96, uploaded=20),
    Parcel("never-delivered", loaded=100, courier=2),
    Parcel("label-still-open", loaded=60, delivered=56, courier=2),
    Parcel("reassigned", loaded=99, delivered=95, decision=Decision.REASSIGN, courier=2),
    Parcel("left-alone", loaded=99, delivered=70, decision=Decision.HOLDOUT, courier=3),
)
STRANGE = (
    Parcel("slow-clock", loaded=98, delivered=98.05, uploaded=94, courier=4),
    Parcel("slow-clock-known-too-late", loaded=98, delivered=98.05, uploaded=10, courier=4),
    Parcel("delivered-twice", loaded=98, delivered=94, courier=4),
    Parcel("loaded-twice", loaded=97, delivered=93, courier=4),
    Parcel("promise-corrected-too-late", loaded=98, delivered=94, courier=4),
    Parcel("loaded-in-1970", loaded=MIDNIGHT / HOUR, courier=4),
    Parcel("promised-for-the-year-9000", loaded=98, delivered=94, courier=4),
)
"""What a clock that is wrong, a second reading or a late correction leave behind, one parcel for each thing."""
ASKED_WRONG: Mapping[str, Mapping[str, str]] = {
    "with-a-capital": {"parcel_type": "Small"},
    "of-an-unknown-type": {"parcel_type": "unheard of"},
    "for-the-year-10000": {"promised_at": "9999-12-31T23:59:59.999999-12:00"},
    "for-the-year-0": {"promised_at": "0001-01-01T00:00:00+12:00"},
    "for-the-year-9000": {"promised_at": "9000-01-01T00:00:00+00:00"},
    "without-a-distance": {"distance_km": "far"},
    "in-metres": {"distance_km": "4250.0"},
}
"""Requests that the service refuses today, and that the lake may have from another day."""
PROMISE = 8
"""Hours from loading to the promise."""


class Bench:
    def __init__(self, runtime: Runtime) -> None:
        self.runtime, self.until = runtime, runtime.clock.now()

    def at(self, hours: float) -> datetime:
        return to_datetime(self.until) - timedelta(hours=hours)

    def provenance(self, number: int, hours: float = 0) -> dict[str, object]:
        return {"_batch_id": "by hand", "_row": number, "_loaded_at": self.at(hours)}

    def order(self, parcel: Parcel, hours: float, distance: float, number: int) -> dict[str, object]:
        return {
            "parcel_id": parcel.name,
            "hub_id": parcel.courier % 2 + 1,
            "courier_id": parcel.courier,
            "zone_id": 5,
            "parcel_type": "small",
            "distance_km": distance,
            "promised_at": self.at(parcel.loaded - PROMISE),
            "created_at": self.at(110),
            "updated_at": self.at(hours),
            **self.provenance(number),
        }

    def scan(self, parcel: Parcel, kind: str, hours: float, uploaded: float, offset: int = 0) -> dict[str, object]:
        return {
            "event_id": f"{kind} {parcel.name}",
            "event_type": kind,
            "event_time": self.at(hours),
            "hub_id": parcel.courier % 2 + 1,
            "scanner_id": "S1",
            "courier_id": parcel.courier,
            "parcel_id": parcel.name,
            "topic": "parcel.scans",
            "partition": 0,
            "offset": offset,
            "kafka_time": self.at(uploaded),
        }

    def prediction(self, parcel: Parcel, decision: Decision, *, shadow_of: str | None = None) -> PredictionRecord:
        return PredictionRecord(
            prediction_id=f"{'shadow' if shadow_of else 'answer'} {parcel.name}",
            request_id=f"request {parcel.name}",
            parcel_id=parcel.name,
            hub_id=parcel.courier % 2 + 1,
            courier_id=parcel.courier,
            zone_id=5,
            requested_at=self.until - int(parcel.loaded * HOUR),
            feature_service="late_delivery_v1",
            model_name="late_delivery",
            model_version=1,
            model_sha256="0" * 64,
            request_inputs={"distance_km": "4.25", "parcel_type": "small", "promised_at": self.at(parcel.loaded - PROMISE).isoformat()},
            joined_values={},
            joined_event_at={},
            joined_available_at={},
            vector=(),
            score=0.5,
            decision=decision,
            shadow_of=shadow_of,
            latency_ms=1.0,
            service_version="test",
        )


def _facts(runtime: Runtime, parcels: Sequence[Parcel] = PARCELS) -> Bench:
    """Half of the readings arrived by the stream and the other half were there before; some of them by both ways."""
    bench = Bench(runtime)
    migrate(runtime)
    orders = [bench.order(parcel, parcel.ordered or 105, 5.0, number) for number, parcel in enumerate(parcels)]
    orders += [bench.order(parcel, parcel.corrected, 7.0, 100 + number) for number, parcel in enumerate(parcels) if parcel.corrected]
    put(runtime.lake, landing_of("orders"), orders)
    old = [bench.at(48).date(), bench.at(24 * 40).date()]
    rates = [
        {"parcel_type": "small", "valid_from": day, "delivery_price": 6.0, "late_penalty": 9.0 + number, "reassign_cost": 3.0, **bench.provenance(number)}
        for number, day in enumerate(old)
    ]
    put(runtime.lake, landing_of("rates"), rates)

    stream: list[dict[str, object]] = []
    history: list[dict[str, object]] = []
    for number, parcel in enumerate(parcels):
        scans = [bench.scan(parcel, "loaded", parcel.loaded, parcel.loaded, 2 * number)]
        if parcel.delivered is not None:
            scans.append(bench.scan(parcel, "delivered", parcel.delivered, parcel.uploaded or parcel.delivered, 2 * number + 1))
        stream += scans if number % 2 else []
        history += [] if number % 2 else scans
    # The same reading again: by the other way, set apart by the stream, and in the overlap of both.
    again = {**stream[0], "kafka_time": bench.at(1), "offset": 900}
    put(runtime.lake, SPECS["staging.parcel_scans"], stream)
    put(runtime.lake, SPECS["silver.late"], [again])
    names = {**OLD_NAMES, "kafka_time": "uploaded_at"}
    rows = [{names[name]: value for name, value in scan.items() if name in names} | bench.provenance(n) for n, scan in enumerate([*history, stream[1]])]
    put(runtime.lake, landing_of("scan_history"), rows)

    asked = [parcel for parcel in parcels if parcel.decision]
    records = [bench.prediction(parcel, parcel.decision or Decision.KEEP) for parcel in asked]
    records += [bench.prediction(parcel, Decision.KEEP, shadow_of=f"answer {parcel.name}") for parcel in asked]
    # The service forgets a request after a week. Whoever uses its id again gets another answer.
    records.append(records[0].model_copy(update={"prediction_id": "answer again", "requested_at": bench.until - HOUR, "decision": Decision.KEEP}))
    runtime.lake.append("gold.predictions", records_table(records))
    return bench


def _strange_facts(runtime: Runtime) -> Bench:
    """The same lake, with every row that has stopped a night or changed what was already closed."""
    named = {parcel.name: parcel for parcel in STRANGE}
    asked = {name: Parcel(name, loaded=98, delivered=94, courier=4) for name in (*ASKED_WRONG, "with-the-id-of-another")}
    bench = _facts(runtime, (*PARCELS, *STRANGE, *asked.values()))
    again = [
        bench.scan(named["delivered-twice"], "delivered", 94.5, 10, 901) | {"event_id": "delivered again"},
        bench.scan(named["loaded-twice"], "loaded", 101, 10, 902) | {"event_id": "loaded again"},
    ]
    put(runtime.lake, SPECS["staging.parcel_scans"], again)
    versions = [
        bench.order(named["promise-corrected-too-late"], 5, 5.0, 901) | {"promised_at": bench.at(96)},
        bench.order(named["promised-for-the-year-9000"], 104, 5.0, 902) | {"promised_at": datetime(9000, 1, 1, tzinfo=UTC)},
    ]
    put(runtime.lake, landing_of("orders"), versions)
    answers = {name: bench.prediction(parcel, Decision.KEEP) for name, parcel in asked.items()}
    records = [answers[name].model_copy(update={"request_inputs": {**answers[name].request_inputs, **wrong}}) for name, wrong in ASKED_WRONG.items()]
    records.append(answers["with-the-id-of-another"].model_copy(update={"request_id": "loading on-time"}))
    runtime.lake.append("gold.predictions", records_table(records))
    return bench


type States = dict[str, list[tuple[int, Micros, Micros, float]]]
"""By view: key, when it happened, since when it could be read and its value."""


def _states(bench: Bench) -> States:
    """Three states for each key before the platform, and one that was published when nobody could use it any more."""
    found: States = {}
    for view in VIEWS.values():
        rows = [(key, bench.until - hours * HOUR, bench.until - (hours - 1) * HOUR, float(key * 100 + hours)) for key in (1, 2, 3) for hours in (110, 101, 98)]
        rows += [(key, bench.until - 2 * DAY, bench.until - 2 * DAY + HOUR, float(key)) for key in (1, 2, 3)]
        found[view.name] = rows
        for spec, part in ((feature_history(view.name, view.features), rows[:9]), (feature_log(view.name, view.features), rows[9:])):
            put(
                bench.runtime.lake,
                spec,
                [
                    {"key": key, "event_at": to_datetime(event_at), "revision": 0, "available_at": to_datetime(available_at)}
                    | dict.fromkeys(view.features, value)
                    for key, event_at, available_at, value in part
                ],
            )
    return found


def night(bench: Bench, stage: Stage = Stage.FACTS) -> TransformReport:
    """Transform and publish the last day, with every blocking check in green."""
    day = utc_day(bench.until - 1)
    report = transform(bench.runtime, stage, day)
    assert [check.check for check in report.checks if check.blocking and not check.passed] == []
    publish_gold(bench.runtime, stage, day)
    return report


@pytest.fixture
def bench(runtime: Runtime) -> Bench:
    return _facts(runtime)


@pytest.fixture
def states(bench: Bench) -> States:
    return _states(bench)


@pytest.fixture(scope="module")
def strange(tmp_path_factory: pytest.TempPathFactory) -> Iterator[tuple[Bench, TransformReport]]:
    """A night over everything strange at once. It is already published, so nothing of it could stop the others."""
    with open_runtime(profile=Profile.LIGHT, paths=Paths(tmp_path_factory.mktemp("strange")), clock=ManualClock(MIDNIGHT)) as runtime:
        bench = _strange_facts(runtime)
        yield bench, night(bench)


@dataclass(frozen=True, slots=True)
class Night:
    """A night that has already been published. Several tests look at it and none of them writes."""

    bench: Bench
    states: States
    facts: TransformReport
    training: TransformReport


@pytest.fixture(scope="module")
def done(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Night]:
    with open_runtime(profile=Profile.LIGHT, paths=Paths(tmp_path_factory.mktemp("night")), clock=ManualClock(MIDNIGHT)) as runtime:
        bench = _facts(runtime)
        states = _states(bench)
        yield Night(bench, states, night(bench), night(bench, Stage.TRAINING))
