"""From a candidate to the service and back. What ``control.model_events`` says is what counts."""

from __future__ import annotations

from dataclasses import replace

import pytest
from sqlalchemy import select

import atlas.models.api as models_api
from atlas.core.checks import CheckResult, Dimension, save_checks
from atlas.core.clock import HOUR, ManualClock
from atlas.core.control import lineage_events, model_events
from atlas.core.errors import ConfigurationError, ConflictError, RefusedError
from atlas.core.features import TrainingSet
from atlas.core.models import MODEL, Candidate, GateReport, ModelEventKind
from atlas.models.api import (
    approve,
    champion,
    evaluate,
    load,
    promote,
    prune,
    register,
    rollback,
    shadow,
    start_shadow,
    sync,
    train,
)
from atlas.models.ledger import Ledger
from atlas.models.registry import Registry
from atlas.modules import Models
from atlas.runtime import Runtime

from .conftest import ME, SERVICE, SPLIT, alive, publish, serve

_: Models = models_api


@pytest.fixture
def known(installation: Runtime, data: TrainingSet) -> TrainingSet:
    return publish(installation, data)


def _candidate(runtime: Runtime, data: TrainingSet, recipe: str = "courier_rate") -> Candidate:
    return train(runtime, recipe, SERVICE, data, SPLIT, 7)


def test_the_same_candidate_has_one_version(installation: Runtime, known: TrainingSet) -> None:
    runtime, candidate = installation, _candidate(installation, known)
    version = register(runtime, candidate, actor=ME)
    assert register(runtime, candidate, actor="another") == version == 1
    assert register(runtime, _candidate(runtime, known, "logistic"), actor=ME) == 2
    for name, snapshot in known.snapshots.items():
        assert runtime.lake.head(name, "training-1") == snapshot
    with runtime.control.connect() as connection:
        rows = connection.execute(select(model_events)).mappings().all()
        events = connection.scalars(select(lineage_events.c.event).where(lineage_events.c.job == "models.register")).all()
    assert [(row["version"], row["event"], row["recipe"]) for row in rows] == [(1, "registered", "courier_rate"), (2, "registered", "logistic")]
    assert rows[0]["training_snapshots"] == dict(known.snapshots)
    assert (rows[0]["sha256"], rows[0]["git_commit"], rows[0]["feature_service"]) == (candidate.sha256, candidate.git_commit[:40], SERVICE.name)
    done = [event for event in events if event["eventType"] == "COMPLETE"]
    assert {item["name"] for item in done[0]["inputs"]} == set(known.snapshots)
    assert [item["name"] for item in done[0]["outputs"]] == [f"models/{MODEL}"]


def test_a_registration_that_died_halfway_is_finished(installation: Runtime, known: TrainingSet) -> None:
    """The version was already in MLflow and nobody had written the event."""
    candidate = _candidate(installation, known)
    stored = Registry(installation).store(candidate)
    assert champion(installation) is None
    assert register(installation, candidate, actor=ME) == stored
    assert Registry(installation).versions() == {stored: candidate.sha256}


def test_a_version_comes_back_as_it_was_registered(installation: Runtime, known: TrainingSet) -> None:
    candidate = _candidate(installation, known)
    version = register(installation, candidate, actor=ME)
    loaded = load(installation, version)
    assert (loaded.version, loaded.sha256, loaded.service, loaded.split) == (version, candidate.sha256, SERVICE, SPLIT)
    with pytest.raises(ConfigurationError, match="9"):
        load(installation, 9)


def test_a_file_that_somebody_changed_in_the_store_is_not_loaded(installation: Runtime, known: TrainingSet) -> None:
    version = register(installation, _candidate(installation, known), actor=ME)
    load(installation, version)
    stored = next(path for path in (installation.paths.state / "mlflow").rglob("model.json"))
    stored.write_text(stored.read_text(encoding="utf-8").replace("0.", "0.1", 1), encoding="utf-8")
    with pytest.raises(RefusedError, match="digest"):
        load(installation, version)


def test_the_way_to_the_service_and_back(installation: Runtime, known: TrainingSet) -> None:
    runtime = installation
    assert champion(runtime) is None
    first = serve(runtime, known, "courier_rate")
    assert champion(runtime) == first
    alive(runtime)
    second = serve(runtime, known, "logistic")
    assert champion(runtime) == second
    assert Registry(runtime).alias() == second

    assert rollback(runtime, actor=ME, reason="it fails") == first
    assert champion(runtime) == first
    assert Registry(runtime).alias() == first
    with pytest.raises(RefusedError, match="earlier"):
        rollback(runtime, actor=ME, reason="again")
    with runtime.control.connect() as connection:
        rows = connection.execute(select(model_events.c.event, model_events.c.version, model_events.c.previous_version, model_events.c.reason)).all()
    assert [tuple(row) for row in rows if row.event in {"promoted", "rolled_back"}] == [
        ("promoted", first, None, "now"),
        ("promoted", second, first, "now"),
        ("rolled_back", first, second, "it fails"),
    ]


def test_going_back_twice_reaches_the_first_of_three(installation: Runtime, known: TrainingSet) -> None:
    """Two orders in a row never bring back the version that was failing."""
    alive(installation)
    versions = [serve(installation, known, recipe) for recipe in ("courier_rate", "logistic", "lightgbm")]
    assert [rollback(installation, actor=ME, reason="it fails") for _ in range(2)] == [versions[1], versions[0]]


def test_a_version_that_was_left_only_comes_back_with_a_promotion(installation: Runtime, known: TrainingSet) -> None:
    alive(installation)
    first, second = (serve(installation, known, recipe) for recipe in ("courier_rate", "logistic"))
    _promote_again(installation, first)
    assert rollback(installation, actor=ME, reason="it fails") == second
    with pytest.raises(RefusedError, match="earlier"):
        rollback(installation, actor=ME, reason="and this one too")
    assert champion(installation) == second
    _promote_again(installation, first)
    assert rollback(installation, actor=ME, reason="it fails") == second, "somebody decided again that both were good"


def _promote_again(runtime: Runtime, version: int) -> None:
    """The whole way to the service for a version that is already registered."""
    serving, ledger = champion(runtime), Ledger(runtime)
    report = GateReport(version=version, sha256=ledger.registered(version).sha256, compared_with=serving, results=())
    ledger.add(version, ModelEventKind.VALIDATED, actor=ME, reason="by hand", gate_report=report)
    approve(runtime, version, actor=ME, reason="it is good again")
    promote(runtime, version, expect=serving, actor=ME, reason="now")


def test_nobody_gets_in_without_every_step(installation: Runtime, known: TrainingSet) -> None:
    runtime = installation
    version = register(runtime, _candidate(runtime, known), actor=ME)
    with pytest.raises(RefusedError, match="gates"):
        approve(runtime, version, actor=ME, reason="in a hurry")
    with pytest.raises(RefusedError, match="approved"):
        promote(runtime, version, expect=None, actor=ME, reason="in a hurry")
    ledger = Ledger(runtime)
    report = GateReport(version=version, sha256=ledger.registered(version).sha256, compared_with=None, results=())
    ledger.add(version, ModelEventKind.VALIDATED, actor=ME, reason="by hand", gate_report=report)
    approve(runtime, version, actor=ME, reason="it is good")
    with pytest.raises(ConflictError, match="5"):
        promote(runtime, version, expect=5, actor=ME, reason="now")
    ledger.add(version, ModelEventKind.REJECTED, actor=ME, reason="somebody looked again")
    with pytest.raises(RefusedError, match="approved"):
        promote(runtime, version, expect=None, actor=ME, reason="now")
    assert champion(runtime) is None


def test_an_approval_is_only_worth_against_what_it_was_compared_with(installation: Runtime, known: TrainingSet) -> None:
    runtime = installation
    alive(runtime)
    first = serve(runtime, known, "courier_rate")
    late = register(runtime, _candidate(runtime, known, "logistic"), actor=ME)
    ledger = Ledger(runtime)
    report = GateReport(version=late, sha256=ledger.registered(late).sha256, compared_with=first, results=())
    ledger.add(late, ModelEventKind.VALIDATED, actor=ME, reason="by hand", gate_report=report)
    approve(runtime, late, actor=ME, reason="better than the first")
    second = serve(runtime, known, "lightgbm")
    with pytest.raises(RefusedError, match="compared"):
        promote(runtime, late, expect=second, actor=ME, reason="now")


def test_a_model_does_not_enter_if_its_features_have_stopped(installation: Runtime, known: TrainingSet, clock: ManualClock) -> None:
    serve(installation, known, "courier_rate")
    alive(installation)
    clock.advance_to(clock.now() + 3 * HOUR)  # the activity of a hub expires after two
    with pytest.raises(RefusedError, match="hub_activity_v1"):
        serve(installation, known, "logistic")


def test_going_back_with_wrong_data_needs_an_order(installation: Runtime, known: TrainingSet) -> None:
    runtime = installation
    alive(runtime)
    first = serve(runtime, known, "courier_rate")
    serve(runtime, known, "logistic")
    red = CheckResult("orders_have_a_hub", Dimension.VALIDITY, "silver.orders", False, True, "3 rows")
    save_checks(runtime.control, [red], runtime.clock.now())
    with pytest.raises(RefusedError, match="orders_have_a_hub"):
        rollback(runtime, actor=ME, reason="it fails")
    assert rollback(runtime, actor=ME, reason="it fails", force=True) == first


def test_the_alias_of_mlflow_is_repaired(installation: Runtime, known: TrainingSet) -> None:
    runtime = installation
    assert sync(runtime) is False, "nothing is in service"
    alive(runtime)
    first = serve(runtime, known, "courier_rate")
    second = serve(runtime, known, "logistic")
    assert sync(runtime) is False
    Registry(runtime).point(first)
    assert sync(runtime) is True
    assert Registry(runtime).alias() == second


def test_only_the_last_candidate_that_nobody_has_judged_is_in_the_shadow(installation: Runtime, known: TrainingSet) -> None:
    runtime = installation
    assert shadow(runtime) is None
    first, second = (register(runtime, _candidate(runtime, known, recipe), actor=ME) for recipe in ("courier_rate", "logistic"))
    start_shadow(runtime, first, actor=ME, reason="look at it")
    start_shadow(runtime, second, actor=ME, reason="look at it")
    assert shadow(runtime) == second
    Ledger(runtime).add(second, ModelEventKind.REJECTED, actor=ME, reason="no")
    assert shadow(runtime) is None
    start_shadow(runtime, second, actor=ME, reason="look at it")
    assert shadow(runtime) == second, "the same order again, in the same instant of a simulated clock"
    with pytest.raises(ConfigurationError, match="9"):
        start_shadow(runtime, 9, actor=ME, reason="who")


def test_the_gates_only_judge_with_the_data_of_the_candidate(installation: Runtime, known: TrainingSet) -> None:
    version = register(installation, _candidate(installation, known), actor=ME)
    other = replace(known, late=1 - known.late)
    with pytest.raises(RefusedError, match="data"):
        evaluate(installation, version, other, actor=ME)


def test_what_does_not_exist_yet_says_so(installation: Runtime) -> None:
    with pytest.raises(ConfigurationError, match="not available"):
        prune(installation)
