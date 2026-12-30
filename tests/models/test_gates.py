"""Each gate, with a candidate that it lets through and with another one that it stops."""

from __future__ import annotations

from collections.abc import Callable, Collection
from dataclasses import replace

import numpy as np
import pytest

from atlas.core.clock import HOUR, MINUTE, ManualClock, to_datetime
from atlas.core.control import model_events
from atlas.core.errors import RefusedError
from atlas.core.features import Floats, JoinedView, TrainingSet
from atlas.core.models import GateResult, ModelEventKind
from atlas.core.predictions import Decision, PredictionRecord, records_table
from atlas.models.api import approve, champion, evaluate, promote, register, start_shadow, train
from atlas.models.evaluation import Trial, gates
from atlas.models.ledger import Ledger
from atlas.modules import LoadedModel
from atlas.runtime import Runtime
from tests.tables import SPECS

from .conftest import RATE, SERVICE, SPLIT, publish
from .conftest import truth as good

GATES = gates()
ME = "somebody"


class Fixed:
    """A model that already knows its answers, to look at the gates and not at the recipes."""

    def __init__(self, answer: Callable[[Floats], Floats]) -> None:
        self._answer = answer

    def predict(self, matrix: Floats) -> Floats:
        return self._answer(matrix)


def flat(matrix: Floats) -> Floats:
    """Right on the average, and nothing else."""
    return 1 / 6 + 1e-6 * np.nan_to_num(matrix[:, RATE])


def _judge(runtime: Runtime, gate: str, data: TrainingSet, new: Callable[[Floats], Floats], old: Callable[[Floats], Floats] | None = flat) -> GateResult:
    def load(version: int) -> LoadedModel:
        answer = new if version == 2 or old is None else old
        return LoadedModel(version, "0" * 64, SERVICE, SPLIT, Fixed(answer))

    return GATES[gate].check(Trial(runtime, 2, "logistic", data, None, None if old is None else 1, load))


def test_the_six_of_the_first_run_are_there() -> None:
    assert GATES.keys() == {"time", "labels", "improvement", "calibration", "safe_load", "shadow"}


def test_time(installation: Runtime, data: TrainingSet) -> None:
    known = publish(installation, data)
    passed = _judge(installation, "time", known, good)
    assert passed.passed, passed.detail
    assert "1000" in passed.detail

    activity = known.joined["hub_activity_v1"]
    ahead = activity.available_at.copy()
    ahead[5] = known.requests.requested_at[5] + 1
    leaky = replace(known, joined={**known.joined, "hub_activity_v1": replace(activity, available_at=ahead)})
    result = _judge(installation, "time", leaky, good)
    assert (result.passed, result.observed) == (False, 1)
    assert "hub_activity_v1" in result.detail

    values = activity.values + 1
    wrong = replace(known, joined={**known.joined, "hub_activity_v1": JoinedView(activity.event_at, activity.available_at, values)})
    result = _judge(installation, "time", wrong, good)
    assert not result.passed
    assert "definition" in result.detail


def test_labels(installation: Runtime, data: TrainingSet) -> None:
    assert _judge(installation, "labels", data, good).passed
    training = int(np.flatnonzero(data.requests.requested_at < SPLIT.training.end)[0])
    closed = data.closed_at.copy()
    closed[training] = SPLIT.validation.start + 1
    result = _judge(installation, "labels", replace(data, closed_at=closed), good)
    assert (result.passed, result.observed) == (False, 1)
    open_label = data.closed_at.copy()
    open_label[-1] = installation.clock.now() + 1
    assert not _judge(installation, "labels", replace(data, closed_at=open_label), good).passed


def test_improvement(installation: Runtime, data: TrainingSet) -> None:
    better = _judge(installation, "improvement", data, good)
    assert better.passed
    assert better.observed is not None
    assert better.observed > 0
    assert "5 days" in better.detail
    assert not _judge(installation, "improvement", data, flat, good).passed
    assert not _judge(installation, "improvement", data, good, good).passed, "the same is not better"


def test_without_a_model_in_service_only_the_courier_rate_enters(installation: Runtime, data: TrainingSet) -> None:
    def check(recipe: str) -> bool:
        def load(version: int) -> LoadedModel:
            return LoadedModel(version, "0" * 64, SERVICE, SPLIT, Fixed(good))

        return GATES["improvement"].check(Trial(installation, 1, recipe, data, None, None, load)).passed

    assert check("courier_rate")
    assert not check("logistic")


def test_calibration(installation: Runtime, data: TrainingSet) -> None:
    assert _judge(installation, "calibration", data, good).passed
    stretched = _judge(installation, "calibration", data, lambda matrix: np.minimum(good(matrix) * 3, 0.99))
    assert not stretched.passed
    assert _judge(installation, "calibration", data, good, None).passed
    # Right on the average and worse for each parcel: the probabilities are the ones of another parcel.
    shuffled = _judge(installation, "calibration", data, lambda matrix: np.random.default_rng(1).permutation(good(matrix)), good)
    assert not shuffled.passed
    assert "Brier" in shuffled.detail


def test_a_model_that_cannot_be_loaded_does_not_pass(installation: Runtime, data: TrainingSet) -> None:
    def load(version: int) -> LoadedModel:
        raise RefusedError("the digest of the model is another one")

    trial = Trial(installation, 2, "logistic", data, None, 1, load)
    with pytest.raises(RefusedError, match="digest"):
        GATES["safe_load"].check(trial)
    assert _judge(installation, "safe_load", data, good).passed


def _answers(runtime: Runtime, count: int, *, missed: Collection[int] = ()) -> None:
    """The last ``count`` minutes, with a request in each one. Those of the minutes ``missed`` have no answer of the candidate."""
    now = runtime.clock.now()

    def record(minute: int, version: int, shadow_of: str | None) -> PredictionRecord:
        return PredictionRecord(
            prediction_id=f"{version} {now - minute * MINUTE}",
            request_id=str(now - minute * MINUTE),
            parcel_id=f"P{minute}",
            hub_id=1,
            courier_id=1,
            zone_id=1,
            requested_at=now - minute * MINUTE,
            feature_service=SERVICE.name,
            model_name="late_delivery",
            model_version=version,
            model_sha256="0" * 64,
            request_inputs={},
            joined_values={},
            joined_event_at={},
            joined_available_at={},
            vector=(),
            score=0.5,
            decision=Decision.KEEP,
            shadow_of=shadow_of,
            latency_ms=1.0,
            service_version="test",
        )

    minutes = range(1, count + 1)
    records = [record(minute, 1, None) for minute in minutes]
    records += [record(minute, 2, f"1 {now - minute * MINUTE}") for minute in minutes if minute not in missed]
    runtime.lake.ensure(SPECS["gold.predictions"])
    runtime.lake.append("gold.predictions", records_table(records))


def _start_shadow(runtime: Runtime) -> None:
    line = {"model": "late_delivery", "version": 2, "sha256": "0" * 64, "recipe": "logistic", "event": ModelEventKind.SHADOWED.value}
    with runtime.control.begin() as connection:
        connection.execute(model_events.insert(), [line | {"actor": ME, "reason": "look at it", "at": to_datetime(runtime.clock.now())}])


def test_shadow(installation: Runtime, data: TrainingSet, clock: ManualClock) -> None:
    assert _judge(installation, "shadow", data, good, None).passed, "there is nobody to be the shadow of"
    never = _judge(installation, "shadow", data, good)
    assert (never.passed, "never" in never.detail) == (False, True)
    _start_shadow(installation)
    clock.advance_to(clock.now() + 23 * HOUR)
    _answers(installation, 100)
    early = _judge(installation, "shadow", data, good)
    assert (early.passed, early.observed) == (False, 23)
    clock.advance_to(clock.now() + HOUR)
    enough = _judge(installation, "shadow", data, good)
    assert enough.passed, enough.detail
    assert "100 of 100" in enough.detail


def test_a_request_without_its_shadow_is_an_error(installation: Runtime, data: TrainingSet, clock: ManualClock) -> None:
    _start_shadow(installation)
    clock.advance_to(clock.now() + 25 * HOUR)
    _answers(installation, 100, missed={50})
    result = _judge(installation, "shadow", data, good)
    assert not result.passed
    assert "99 of 100" in result.detail


def test_what_was_asked_before_the_service_knew_of_the_shadow_is_nobodys_error(installation: Runtime, data: TrainingSet, clock: ManualClock) -> None:
    """The service takes seconds to find out. Its day begins with the last request that nobody could give to the candidate."""
    _start_shadow(installation)
    clock.advance_to(clock.now() + 3 * MINUTE)
    _answers(installation, 3, missed={2, 3})
    clock.advance_to(clock.now() + 24 * HOUR - 2 * MINUTE - 1)
    _answers(installation, 100)
    early = _judge(installation, "shadow", data, good)
    assert (early.passed, early.observed) == (False, pytest.approx(24, abs=1e-6))
    clock.advance_to(clock.now() + 1)
    enough = _judge(installation, "shadow", data, good)
    assert enough.passed, enough.detail
    assert "101 of 101" in enough.detail


def test_a_candidate_that_never_answered_does_not_pass(installation: Runtime, data: TrainingSet, clock: ManualClock) -> None:
    _start_shadow(installation)
    clock.advance_to(clock.now() + 25 * HOUR)
    _answers(installation, 100, missed=range(1, 101))
    result = _judge(installation, "shadow", data, good)
    assert (result.passed, "0 of 100" in result.detail) == (False, True)


def test_a_shadow_that_nobody_asked_proves_nothing(installation: Runtime, data: TrainingSet, clock: ManualClock) -> None:
    _start_shadow(installation)
    installation.lake.ensure(SPECS["gold.predictions"])
    clock.advance_to(clock.now() + 25 * HOUR)
    assert not _judge(installation, "shadow", data, good).passed


def test_the_whole_way_with_the_real_gates(installation: Runtime, data: TrainingSet) -> None:
    runtime, known = installation, publish(installation, data)
    runtime.lake.ensure(SPECS["gold.predictions"])
    first = register(runtime, train(runtime, "courier_rate", SERVICE, known, SPLIT, 7), actor=ME)
    report = evaluate(runtime, first, known, actor=ME)
    assert report.passed, [result for result in report.results if not result.passed]
    assert {result.gate for result in report.results} == GATES.keys()
    approve(runtime, first, actor=ME, reason="reference")
    promote(runtime, first, expect=None, actor=ME, reason="first")

    second = register(runtime, train(runtime, "logistic", SERVICE, known, SPLIT, 7), actor=ME)
    start_shadow(runtime, second, actor=ME, reason="look at it")
    report = evaluate(runtime, second, known, actor=ME)
    assert {result.gate for result in report.results if not result.passed} == {"shadow"}, "it has not been a day in the shadow"
    assert report.compared_with == first
    last = Ledger(runtime).events()[-1]
    assert (last.event, last.gate_report) == (ModelEventKind.REJECTED, report)
    with pytest.raises(RefusedError):
        approve(runtime, second, actor=ME, reason="in a hurry")
    assert champion(runtime) == first


@pytest.mark.parametrize("left", ["nothing", "only parcels on time"])
def test_without_enough_test_days_the_verdict_is_a_rejection(installation: Runtime, data: TrainingSet, left: str) -> None:
    """The recipes see the first two blocks, so a version can be trained and registered before anybody notices."""
    runtime, asked = installation, data.requests.requested_at
    kept = data.select((asked < SPLIT.test.start) | (data.late == 0) & (left != "nothing"))
    known = publish(runtime, kept)
    runtime.lake.ensure(SPECS["gold.predictions"])
    version = register(runtime, train(runtime, "courier_rate", SERVICE, known, SPLIT, 7), actor=ME)
    report = evaluate(runtime, version, known, actor=ME)
    assert not report.passed
    failed = {result.gate: result.detail for result in report.results if not result.passed}
    assert "calibration" in failed
    assert all("test days" in reason for reason in failed.values()), failed
    assert Ledger(runtime).events()[-1].event is ModelEventKind.REJECTED


def test_a_gate_that_cannot_look_does_not_pass(installation: Runtime, data: TrainingSet) -> None:
    """The model was changed after registering it: the report says why, and nothing is raised."""
    runtime, known = installation, publish(installation, data)
    version = register(runtime, train(runtime, "courier_rate", SERVICE, known, SPLIT, 7), actor=ME)
    stored = next(path for path in (runtime.paths.state / "mlflow").rglob("model.json"))
    stored.write_text("{}", encoding="utf-8")
    report = evaluate(runtime, version, known, actor=ME)
    results = {result.gate: result for result in report.results}
    assert not results["safe_load"].passed
    assert "digest" in results["safe_load"].detail
    assert not report.passed
