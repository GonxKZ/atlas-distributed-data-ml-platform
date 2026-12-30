"""The run that passes through every piece, in the order that the schedules of the full profile will have.

All the days except the last two are history, and are loaded at once. The first live day is answered by the rate of the
courier, with a candidate in the shadow, and the second one by the candidate until noon, when somebody goes back.

It is a reduced mode: with 300 parcels a day a model can be told from the rate of the courier, and two similar models cannot
be told apart. The seed 7 is one of those whose candidate passes every gate. With another seed the run can end with the
rate still in service, which is a right end too.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable
from contextlib import ExitStack
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from typing import Final

import numpy as np

from atlas.core.clock import DAY, HOUR, MINUTE, ManualClock, Micros, from_datetime, to_datetime, utc_day
from atlas.core.errors import ConfigurationError, RefusedError
from atlas.core.events import ScanType
from atlas.core.features import Entity, FeatureService, Floats, TrainingSet
from atlas.core.lineage import model, source, table, topic
from atlas.core.models import MODEL, GateReport, Period, Split
from atlas.core.predictions import Prediction
from atlas.demo.summary import Summary
from atlas.events import api as events
from atlas.features import api as features
from atlas.features.matrix import build_matrix
from atlas.ingestion import api as ingestion
from atlas.lake import api as lake
from atlas.lineage import api as lineage
from atlas.models import api as models
from atlas.models import metrics
from atlas.modules import Company, Join, LightStream, Predictor, PublisherProcess, Stage, WorldSpec
from atlas.runtime import Runtime
from atlas.serving import api as serving
from atlas.simulator import api as simulator
from atlas.transforms import api as transforms

ACTOR: Final = "atlas demo"
TICK: Final = 30 * MINUTE
"""Simulated time between two publications. Each commit copies the list of versions of its table, so more of them cost twice."""
START: Final = from_datetime(datetime(2026, 4, 6, tzinfo=UTC))
LIVE_DAYS: Final = 2
SMALLEST: Final = 18
MOVES_THE_MODEL: Final = (source("orders"), source("rates"), source("scan_history"), topic("parcel.scans"))
"""What ``late_delivery_v1`` and its decisions depend on."""
_SERVICE: Final = "late_delivery_v1"
_RIVALS: Final = ("logistic", "lightgbm")
_REFERENCE: Final = "courier_rate"


@dataclass(frozen=True, slots=True)
class Plan:
    """What each day of the world is for."""

    spec: WorldSpec
    split: Split


def plan(*, seed: int, days: int, parcels_per_day: int = 300) -> Plan:
    """Share the days out as in sixty: 14 to fill the rates of 28 days, 21 to train, 5 to choose and 9 to judge."""
    if days < SMALLEST:
        raise ConfigurationError(f"the run needs {SMALLEST} days at least: the labels take three to close, and three blocks have to wait for them")
    free = days - LIVE_DAYS - 3 * 3
    warm, validation, test = (max(1, round(free * share / 49)) for share in (14, 5, 9))
    split = split_of(START + warm * DAY, training=free - warm - validation - test, validation=validation, test=test)
    return Plan(WorldSpec(seed, START, days, parcels_per_day, live_from=START + (days - LIVE_DAYS) * DAY), split)


def split_of(first: Micros, *, training: int, validation: int, test: int) -> Split:
    """Blocks of whole days with three days between them, which is what a label takes to close."""
    a = Period(first, first + training * DAY)
    b = Period(a.end + 3 * DAY, a.end + (3 + validation) * DAY)
    return Split(a, b, Period(b.end + 3 * DAY, b.end + (3 + test) * DAY))


def hourly(runtime: Runtime) -> None:
    for name in ingestion.sources():
        ingestion.ingest(runtime, name)


def nightly(runtime: Runtime, day: date) -> None:
    """What happens after midnight with a closed day. A red check stops it, and Gold stays as it was."""
    transforms.transform(runtime, Stage.FACTS, day)
    transforms.publish_gold(runtime, Stage.FACTS, day)


def after_publishing(runtime: Runtime, day: date) -> None:
    """The rest of the night, which stops nobody."""
    features.check_parity(runtime, day)
    lake.maintain(runtime, day)


def training_data(runtime: Runtime, day: date, period: Period) -> TrainingSet:
    transforms.transform(runtime, Stage.TRAINING, day)
    transforms.publish_gold(runtime, Stage.TRAINING, day)
    return features.training_set(runtime, period)


@dataclass(slots=True)
class Live:
    """The company and the platform, each one doing its part while the clock moves."""

    runtime: Runtime
    clock: ManualClock
    company: Company
    stream: LightStream
    publisher: PublisherProcess
    predictor: Predictor
    late: int = 0
    answers: list[Prediction] = field(default_factory=list[Prediction])

    def until(self, instant: Micros) -> None:
        while self.clock.now() < instant:
            end = self.clock.now() + TICK
            for moment, request in self.company.requests_until(end):
                self.clock.advance_to(moment)
                answer = self.predictor.predict(request)
                self.company.obey(answer)
                self.answers.append(answer)
            self.clock.advance_to(end)
            self.company.advance(self.runtime.events, end)
            self.late += self.stream.run_once().late
            if end % HOUR == 0:
                hourly(self.runtime)
            self.publisher.run_once()


def run(runtime: Runtime, clock: ManualClock, chosen: Plan, tell: Callable[[str], None]) -> Summary:
    """Fails with ``RefusedError`` if something that the platform promises does not happen."""
    with ExitStack() as stack:
        company = stack.enter_context(simulator.open_company(chosen.spec, runtime.paths))
        story = _Story(runtime, clock, chosen, tell, company, features.services()[_SERVICE])
        data = story.load_what_there_was()
        first = story.put_the_reference_in_service(data)
        second, recipe = story.put_a_candidate_in_the_shadow(data)
        publisher = stack.enter_context(features.open_publisher(runtime))
        publisher.run_once()
        predictor = stack.enter_context(serving.open_predictor(runtime))
        live = Live(runtime, clock, company, events.light_stream(runtime), publisher, predictor)
        story.live_the_first_day(live, first)
        followed = story.live_the_second_day(live, first, second, data)
        story.stop_the_wrong_union(recipe)
        return story.count(live, data, followed, {"rate of the courier": first, recipe: second})


@dataclass(slots=True)
class _Story:
    """The chapters of the run, in order."""

    runtime: Runtime
    clock: ManualClock
    chosen: Plan
    tell: Callable[[str], None]
    company: Company
    service: FeatureService
    reports: dict[int, GateReport] = field(default_factory=dict[int, GateReport])
    in_service: list[tuple[str, int]] = field(default_factory=list[tuple[str, int]])

    @property
    def yesterday(self) -> date:
        return utc_day(self.clock.now()) - timedelta(days=1)

    @property
    def studied(self) -> Period:
        """From the first training day to the last test day."""
        return Period(self.chosen.split.training.start, self.chosen.split.test.end)

    def load_what_there_was(self) -> TrainingSet:
        """Everything that existed before the platform, as if it had always been there."""
        lake.migrate(self.runtime)
        self.tell(f"{self.chosen.spec.days} days of {self.chosen.spec.parcels_per_day} parcels: loading what there was before the platform")
        self.company.advance(self.runtime.events, self.clock.now())
        hourly(self.runtime)
        nightly(self.runtime, self.yesterday)
        for view in self.service.views:
            features.rebuild_history(self.runtime, view)
        data = training_data(self.runtime, self.yesterday, self.studied)
        self.tell(f"{len(data)} rows to train, choose and judge")
        return data

    def put_the_reference_in_service(self, data: TrainingSet) -> int:
        """The first version is always the rate of the courier: something to compare with, and somewhere to go back to."""
        version = self._train(_REFERENCE, data=data)[0]
        _promise(self._judge(version, data), f"version {version} is the reference, and it does not pass the gates")
        models.approve(self.runtime, version, actor=ACTOR, reason="the reference for everything that comes later")
        models.promote(self.runtime, version, expect=None, actor=ACTOR, reason="first version")
        self.in_service.append((self._now(), version))
        return version

    def put_a_candidate_in_the_shadow(self, data: TrainingSet) -> tuple[int, str]:
        """Only the recipe that does best on the validation days gets to see the test days."""
        version, recipe = self._train(*_RIVALS, data=data)
        models.start_shadow(self.runtime, version, actor=ACTOR, reason="best on the validation days")
        self.tell(f"version {version} is a {recipe}, and begins in the shadow")
        return version, recipe

    def live_the_first_day(self, live: Live, first: int) -> None:
        live.until(self.clock.now() + DAY)
        nightly(self.runtime, self.yesterday)
        after_publishing(self.runtime, self.yesterday)
        self.tell(f"first live day: {len(live.answers)} answers of version {first}")

    def live_the_second_day(self, live: Live, first: int, second: int, data: TrainingSet) -> Prediction:
        """After a day in the shadow, the candidate has everything that the gates ask for. At noon, somebody goes back."""
        accepted = self._judge(second, data)
        if accepted:
            models.approve(self.runtime, second, actor=ACTOR, reason="it passed every gate")
            models.promote(self.runtime, second, expect=first, actor=ACTOR, reason="better than the rate of the courier")
            self._take(live, second)
        live.until(self.clock.now() + DAY // 2)
        followed, before = live.answers[-1], len(live.answers)
        if accepted:
            back = models.rollback(self.runtime, actor=ACTOR, reason="rehearsal")
            _promise(back == first, f"the way back leads to version {back}")
            self._take(live, first)
        live.until(self.clock.now() + DAY // 2)
        after = live.answers[before:]
        _promise(bool(after) and all(answer.version == first for answer in after), f"the answers of the afternoon are not of version {first}")
        self.tell(f"second live day: {before} answers until noon, and {len(after)} more of version {first}")
        return followed

    def stop_the_wrong_union(self, recipe: str) -> None:
        """A model that learned from values that nobody could read yet looks better than it is."""
        wrong = features.training_set(self.runtime, self.studied, join=Join.HAPPENED)
        version = self._train(recipe, data=wrong)[0]
        self._judge(version, wrong)
        failed = {result.gate for result in self.reports[version].results if not result.passed}
        _promise("time" in failed, "a model that saw the future passed the gate of time")

    def count(self, live: Live, data: TrainingSet, followed: Prediction, versions: dict[str, int]) -> Summary:
        """Look for the promises that are left in what the run has written."""
        read, spec, split = self.runtime.lake.read, self.chosen.spec, self.chosen.split
        parity = [features.check_parity(self.runtime, self.yesterday - timedelta(days=back)) for back in (1, 0)]
        _promise(all(report.compared > 0 and report.differences == 0 for report in parity), "what was served is not what the log says")
        known = lineage.load_events(self.runtime)
        lost = [origin.name for origin in MOVES_THE_MODEL if not lineage.reaches(known, origin, table("gold.predictions"))]
        _promise(not lost, f"{', '.join(lost)} does not reach gold.predictions")
        _promise(lineage.reaches(known, table("gold.training_set"), model(MODEL)), "the training set does not reach the model")
        trace = lineage.trace(self.runtime, followed.prediction_id)
        kinds = Counter(map(str, read("bronze.events", columns=["event_type"])["event_type"].to_pylist()))
        return Summary(
            seed=spec.seed,
            days=spec.days,
            parcels_per_day=spec.parcels_per_day,
            old_readings=read("bronze.scan_history", columns=["_row"]).num_rows,
            messages=kinds.total(),
            heartbeats=kinds[ScanType.HEARTBEAT.value],
            rejected=dict(Counter(map(str, read("bronze.rejected", columns=["error_code"])["error_code"].to_pylist()))),
            late=live.late,
            windows=read("gold.windows_live", columns=["hub_id"]).num_rows,
            rows={name: len(_within(data, getattr(split, name))) for name in Split.__slots__},
            recipe=[*versions][-1],
            auc=_compared(self.runtime, data, split, self.company.risk(data.parcel_id), versions),
            gates={version: {result.gate: result.passed for result in report.results} for version, report in self.reports.items()},
            reasons={
                version: "; ".join(result.detail for result in report.results if not result.passed)
                for version, report in self.reports.items()
                if not report.passed
            },
            in_service=tuple(self.in_service),
            answers=len(live.answers),
            compared=sum(report.compared for report in parity),
            differences=sum(report.differences for report in parity),
            traced=followed.prediction_id,
            traced_readings=len({reading.position for value in trace.values for reading in value.readings}),
        )

    def _train(self, *recipes: str, data: TrainingSet) -> tuple[int, str]:
        """Register the one that does best on the validation days."""
        split, seed = self.chosen.split, self.chosen.spec.seed
        candidates = [models.train(self.runtime, recipe, self.service, data, split, seed) for recipe in recipes]
        best = min(candidates, key=lambda candidate: candidate.metrics["log_loss"])
        return models.register(self.runtime, best, actor=ACTOR), best.recipe

    def _judge(self, version: int, data: TrainingSet) -> bool:
        report = self.reports[version] = models.evaluate(self.runtime, version, data, actor=ACTOR, truth=self.company.risk(data.parcel_id))
        self.tell(f"version {version}: " + ", ".join(f"{result.gate} {'passed' if result.passed else 'FAILED'}" for result in report.results))
        return report.passed

    def _take(self, live: Live, version: int) -> None:
        _promise(live.predictor.refresh() and live.predictor.version == version, f"the service did not take version {version}")
        self.in_service.append((self._now(), version))

    def _now(self) -> str:
        return f"{to_datetime(self.clock.now()):%Y-%m-%d %H:%M}"


def _compared(runtime: Runtime, data: TrainingSet, split: Split, risk: Floats, versions: dict[str, int]) -> dict[str, float]:
    """AUC of each one on the test days, from the simplest rate to what only the simulator knows."""
    training, test, asked = _within(data, split.training), _within(data, split.test), data.requests.requested_at
    hubs, matrix = training.keys[Entity.HUB], build_matrix(test.requests, test.joined, features.services()[_SERVICE])
    rates = {hub: float(np.average(training.late[hubs == hub], weights=training.weight[hubs == hub])) for hub in np.unique(hubs).tolist()}
    scores: dict[str, Floats] = {"rate of the hub": np.array([rates.get(hub, 0.0) for hub in test.keys[Entity.HUB].tolist()])}
    scores |= {name: models.load(runtime, version).model.predict(matrix) for name, version in versions.items()}
    scores["the truth"] = risk[(asked >= split.test.start) & (asked < split.test.end)]
    return {name: round(metrics.auc(test.late, score, test.weight), 4) for name, score in scores.items()}


def _within(data: TrainingSet, block: Period) -> TrainingSet:
    return data.select((data.requests.requested_at >= block.start) & (data.requests.requested_at < block.end))


def _promise(kept: bool, otherwise: str) -> None:
    if not kept:
        raise RefusedError(otherwise)
