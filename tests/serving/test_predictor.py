"""What the service answers, what it writes down, and what it does when something is missing."""

from __future__ import annotations

from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from typing import Any

import numpy as np
import pytest
from hypothesis import HealthCheck, given, reject, settings
from hypothesis import strategies as st
from pydantic import ValidationError
from sqlalchemy import delete, update

import atlas.serving.api as serving_api
from atlas.core.clock import HOUR, MINUTE, SECOND, ManualClock, from_datetime, to_datetime
from atlas.core.control import hub_rates, prediction_outbox
from atlas.core.errors import ConfigurationError, ConflictError
from atlas.core.features import RequestBlock, TrainingSet
from atlas.core.predictions import Decision, left_alone, records_table
from atlas.features.api import open_publisher
from atlas.features.matrix import build_matrix
from atlas.lake.api import migrate
from atlas.models.api import evaluate, load, rollback, start_shadow, train
from atlas.models.api import register as register_model
from atlas.modules import Serving
from atlas.runtime import Runtime
from atlas.serving.api import open_predictor
from tests.models.conftest import ME, SERVICE, SPLIT, alive, publish, serve

from .conftest import publish_online, request, written

_: Serving = serving_api


@pytest.fixture
def known(ready: Runtime, data: TrainingSet) -> TrainingSet:
    return publish(ready, data)


def _change_a_file_of(runtime: Runtime, version: int) -> None:
    sha256 = load(runtime, version).sha256
    folders = [path.parent for path in (runtime.paths.state / "mlflow" / "artifacts").rglob("manifest.json")]
    from atlas.models.artifact import digest

    folder = next(folder for folder in folders if digest(folder) == sha256)
    (folder / "manifest.json").write_text("{}", encoding="utf-8")


def test_without_a_model_it_answers_the_rate_of_the_hub(ready: Runtime) -> None:
    with open_predictor(ready) as predictor:
        assert predictor.version is None
        answer = predictor.predict(request())
        assert (answer.score, answer.decision, answer.version) == (0.1, Decision.FALLBACK, None)
        assert predictor.predict(request(2, hub_id=77)).score == pytest.approx(0.2), "the mean of the hubs that are known"
    first = written(ready)[0]
    assert (first.prediction_id, first.decision, first.model_version, first.vector) == (answer.prediction_id, Decision.FALLBACK, None, ())
    assert first.requested_at == ready.clock.now()


def test_without_anything_to_answer_with_it_does_not_invent(ready: Runtime) -> None:
    with ready.control.begin() as connection:
        connection.execute(delete(hub_rates))
    with open_predictor(ready) as predictor, pytest.raises(ConfigurationError, match="Gold"):
        predictor.predict(request())
    assert written(ready) == []


def test_the_answer_of_a_model(ready: Runtime, known: TrainingSet) -> None:
    version = serve(ready, known, "courier_rate")
    parcels = {left_alone(f"P{number:06}"): number for number in range(1, 60)}
    now = ready.clock.now()
    with open_predictor(ready) as predictor:
        assert predictor.version == version
        answer = predictor.predict(request(parcels[False]))
        assert (answer.score, answer.version) == (0.25, version), "the rate of the courier that is online"
        assert answer.decision is Decision.REASSIGN, "0.25 of 10 is more than 2"
        assert predictor.predict(request(parcels[True])).decision is Decision.HOLDOUT
        assert predictor.predict(request(97, parcel_type="pallet")).decision is Decision.KEEP, "nobody knows what it costs"
        publish_online(ready, incidents=5, rate=0.19, minutes_ago=10)
        assert predictor.predict(request(98)).decision is Decision.KEEP
        unknown = predictor.predict(request(99, courier_id=5))
        assert unknown.version == version
        assert unknown.score != 0.19, "a courier without history has the rate of all of them"
    record = written(ready)[0]
    assert record.prediction_id == answer.prediction_id
    assert (record.requested_at, record.feature_service, record.shadow_of) == (now, SERVICE.name, None)
    assert record.model_sha256 == load(ready, version).sha256
    assert record.joined_values == {"hub_activity_v1__incidents": 5, "hub_activity_v1__loaded": 9, "courier_history_v1__late_rate_28d": 0.25}
    assert record.joined_event_at == {view.name: now - 20 * MINUTE for view in SERVICE.views}
    assert record.joined_available_at == {view.name: now - 15 * MINUTE for view in SERVICE.views}
    assert record.request_inputs == {"distance_km": "7.4", "parcel_type": "small", "promised_at": request().promised_at.isoformat()}
    assert record.vector[-3:] == (5, 9, 0.25)
    assert record.latency_ms > 0
    empty = written(ready)[-1]
    assert (empty.joined_values["courier_history_v1__late_rate_28d"], empty.joined_event_at["courier_history_v1"]) == (None, None)
    assert empty.vector[-1] is None


LETTERS = "\0 a~ñ€\U0001f600"
"""One of each kind and of each length in UTF-8. Hypothesis takes long to prepare the whole of Unicode, and a busy machine half a minute."""
WILD: Mapping[str, st.SearchStrategy[object]] = {
    "request_id": st.text(LETTERS, min_size=1, max_size=64) | st.text("!a~", min_size=1, max_size=64),
    "parcel_id": st.text(LETTERS, min_size=1, max_size=32),
    **dict.fromkeys(("hub_id", "courier_id", "zone_id"), st.integers(1, 1 << 33)),
    "distance_km": st.floats(0, 200),
    "parcel_type": st.sampled_from(["envelope", "small", "medium", "large", "pallet"]) | st.text(LETTERS, min_size=1, max_size=32),
    "promised_at": st.datetimes(timezones=st.sampled_from([timezone(timedelta(hours=hours)) for hours in (-12, 0, 14)])),
}
"""More than the contract admits, field by field."""


@settings(deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(changes=st.sampled_from(sorted(WILD)).flatmap(lambda name: st.fixed_dictionaries({name: WILD[name]})))
def test_every_request_that_is_accepted_fits_in_the_lake(ready: Runtime, changes: dict[str, Any]) -> None:
    """All the answers that wait go to the lake together, so one that did not fit would stop the others."""
    try:
        asked = request(**changes)
    except ValidationError:
        reject()
    with ready.control.begin() as connection:
        connection.execute(delete(prediction_outbox))
    with open_predictor(ready) as predictor:
        predictor.predict(asked)
    (row,) = records_table(written(ready)).to_pylist()
    assert [row[name] for name in ("request_id", "parcel_id", "hub_id", "courier_id", "zone_id")] == [
        asked.request_id, asked.parcel_id, asked.hub_id, asked.courier_id, asked.zone_id,
    ]  # fmt: skip
    promised = datetime.fromisoformat(dict(row["request_inputs"])["promised_at"])
    assert to_datetime(from_datetime(promised)) == asked.promised_at


def test_the_same_request_gets_the_same_answer(ready: Runtime, known: TrainingSet, clock: ManualClock) -> None:
    first = serve(ready, known, "courier_rate")
    with open_predictor(ready) as predictor:
        answer = predictor.predict(request())
        clock.advance_to(clock.now() + 5 * MINUTE)
        publish_online(ready, incidents=0, rate=0.9, minutes_ago=1)
        alive(ready)
        serve(ready, known, "logistic")
        assert predictor.refresh()
        assert predictor.predict(request()) == answer
    with open_predictor(ready) as another:
        assert another.predict(request()) == answer, "also after a restart"
        assert another.predict(request(2)).version != first
        with pytest.raises(ConflictError, match="another parcel") as refused:
            another.predict(request(1, parcel_id="P000999"))
        assert "P000001" not in str(refused.value), "whoever tries an id does not learn whose it was"
    assert len(written(ready)) == 2


def test_two_that_ask_the_same_at_once(ready: Runtime, known: TrainingSet) -> None:
    serve(ready, known, "courier_rate")
    with open_predictor(ready) as predictor, ThreadPoolExecutor(8) as pool:
        answers = list(pool.map(predictor.predict, [request(number % 4) for number in range(32)]))
    assert len({answer.prediction_id for answer in answers}) == 4
    assert len(written(ready)) == 4


def test_a_candidate_in_the_shadow_scores_and_nobody_sees_it(ready: Runtime, known: TrainingSet) -> None:
    first = serve(ready, known, "courier_rate")
    second = register_model(ready, train(ready, "logistic", SERVICE, known, SPLIT, 7), actor=ME)
    with open_predictor(ready) as predictor:
        predictor.predict(request(1))
        start_shadow(ready, second, actor=ME, reason="look at it")
        assert predictor.refresh()
        assert not predictor.refresh()
        answer = predictor.predict(request(2))
        assert (predictor.version, answer.version, answer.score) == (first, first, 0.25)
    before, visible, hidden = written(ready)
    assert before.shadow_of is None
    assert (hidden.shadow_of, hidden.model_version) == (visible.prediction_id, second)
    assert hidden.prediction_id != visible.prediction_id
    block = RequestBlock(np.array([visible.requested_at]), np.array([from_datetime(request().promised_at)]), np.array([7.4]), ["small"])
    keys: Mapping[Any, int] = {view.entity: 1 for view in SERVICE.views}
    expected = load(ready, second).model.predict(build_matrix(block, ready.online.join(SERVICE, keys), SERVICE))[0]
    assert hidden.score == expected != visible.score


def test_a_shadow_that_begins_with_the_service_open_can_pass_its_gate(ready: Runtime, known: TrainingSet, clock: ManualClock) -> None:
    """The service asks every ten seconds who is in the shadow, and somebody asks for a prediction before it knows."""
    migrate(ready)
    serve(ready, known, "courier_rate")
    second = register_model(ready, train(ready, "logistic", SERVICE, known, SPLIT, 7), actor=ME)
    with open_predictor(ready) as predictor, open_publisher(ready) as publisher:
        start_shadow(ready, second, actor=ME, reason="look at it")
        predictor.predict(request(1))
        clock.advance_to(clock.now() + 10 * SECOND)
        assert predictor.refresh()
        for number in range(2, 27):
            predictor.predict(request(number))
            clock.advance_to(clock.now() + HOUR)
        publisher.run_once()
    shadow = next(result for result in evaluate(ready, second, known, actor=ME).results if result.gate == "shadow")
    assert shadow.passed, shadow.detail
    assert "25 of 25" in shadow.detail


def test_a_shadow_that_cannot_be_loaded_does_not_disturb(ready: Runtime, known: TrainingSet) -> None:
    first = serve(ready, known, "courier_rate")
    second = register_model(ready, train(ready, "logistic", SERVICE, known, SPLIT, 7), actor=ME)
    start_shadow(ready, second, actor=ME, reason="look at it")
    _change_a_file_of(ready, second)
    with open_predictor(ready) as predictor:
        assert predictor.predict(request()).version == first
    assert [record.model_version for record in written(ready)] == [first]


def test_a_new_version_that_cannot_be_loaded_leaves_the_one_that_was(ready: Runtime, known: TrainingSet) -> None:
    alive(ready)
    first = serve(ready, known, "courier_rate")
    with open_predictor(ready) as predictor:
        second = serve(ready, known, "logistic")
        _change_a_file_of(ready, second)
        assert not predictor.refresh()
        assert predictor.predict(request()).version == first


class _Broken:
    def __getattr__(self, name: str) -> Any:
        raise OSError("the online store does not answer")


def test_without_the_online_store_it_answers_the_rate(ready: Runtime, known: TrainingSet) -> None:
    serve(ready, known, "courier_rate")
    broken: Any = _Broken()
    with open_predictor(replace(ready, online=broken)) as predictor:
        answer = predictor.predict(request())
    assert (answer.score, answer.decision, answer.version) == (0.1, Decision.FALLBACK, None)
    assert [record.decision for record in written(ready)] == [Decision.FALLBACK]


def test_a_decision_that_cannot_be_written_down_is_not_given(ready: Runtime, known: TrainingSet) -> None:
    """A parcel sent apart without a trace would look later like one that arrived on time by itself."""
    serve(ready, known, "courier_rate")
    with open_predictor(ready) as predictor:
        assert predictor.predict(request(1)).decision in {Decision.REASSIGN, Decision.HOLDOUT}
        prediction_outbox.drop(ready.control)
        answer = predictor.predict(request(2))
        assert (answer.decision, answer.version) == (Decision.FALLBACK, None)
        prediction_outbox.create(ready.control)
        assert predictor.predict(request(3)).version is not None, "it comes back by itself"
    assert [record.request_id for record in written(ready)] == ["request-3"]


def test_refresh_brings_the_version_and_the_rates_in_force(ready: Runtime, known: TrainingSet) -> None:
    with open_predictor(ready) as predictor:
        assert not predictor.refresh()
        with ready.control.begin() as connection:
            connection.execute(update(hub_rates).values(late_rate=0.4))
        assert not predictor.refresh(), "the version is the same"
        assert predictor.predict(request(1)).score == 0.4
        alive(ready)
        first = serve(ready, known, "courier_rate")
        assert predictor.refresh()
        assert predictor.version == first
        second = serve(ready, known, "logistic")
        assert predictor.predict(request(2)).version == first, "nobody has told it yet"
        assert predictor.refresh()
        assert predictor.predict(request(3)).version == second
        rollback(ready, actor=ME, reason="it fails")
        assert predictor.refresh()
        assert predictor.predict(request(4)).version == first
