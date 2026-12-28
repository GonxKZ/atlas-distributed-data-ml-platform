"""Requests with a known answer, so that a recipe has something to learn, and an installation where to register it."""

from __future__ import annotations

import shutil
from dataclasses import replace
from pathlib import Path

import numpy as np
import pytest

from atlas.core.clock import DAY, HOUR, MINUTE, Micros, to_datetime
from atlas.core.features import Entity, FeatureService, Floats, JoinedView, RequestBlock, TrainingSet
from atlas.core.models import GateReport, ModelEventKind, Period, Split
from atlas.core.settings import Paths, Profile
from atlas.core.tables import TableSpec, feature_log
from atlas.features.api import services
from atlas.features.matrix import PARCEL_TYPES
from atlas.models.api import approve, champion, promote, register, train
from atlas.models.ledger import Ledger
from atlas.runtime import Runtime, open_runtime
from tests.conftest import MIDNIGHT
from tests.tables import SPECS, put

ME = "somebody"
SERVICE: FeatureService = services()["late_delivery_v1"]
DAYS = 25
START: Micros = MIDNIGHT - (DAYS + 3) * DAY
INCIDENTS, RATE = (SERVICE.columns.index(name) for name in ("hub_activity_v1__incidents", "courier_history_v1__late_rate_28d"))
SPLIT = Split(Period(START, START + 10 * DAY), Period(START + 13 * DAY, START + 17 * DAY), Period(START + 20 * DAY, START + DAYS * DAY))


def risk(incidents: Floats, rate: Floats) -> Floats:
    """The rate of the courier, doubled by each incident. On average it is still the rate, so announcing the rate is not lying."""
    return np.minimum(rate * 2**incidents / np.exp(1.5), 0.95)


def truth(matrix: Floats) -> Floats:
    """The risk of each request, as far as its columns let somebody know it. No model can do better on average."""
    return risk(matrix[:, INCIDENTS], np.nan_to_num(matrix[:, RATE], nan=1 / 6))


def requests(seed: int = 1, per_day: int = 80) -> TrainingSet:
    """Everybody who asks for a hub in the same half hour sees the same state, and the same happens with a courier and a day."""
    random = np.random.default_rng(seed)
    rows = DAYS * per_day
    asked = np.sort(START + random.integers(0, DAYS, rows) * DAY + random.integers(7 * HOUR, 19 * HOUR, rows))
    hub, courier, slot, day = random.integers(1, 7, rows), random.integers(1, 31, rows), (asked - START) // (30 * MINUTE), (asked - START) // DAY
    incidents = random.poisson(1.5, (7, DAYS * 48)).astype(float)[hub, slot]
    rate, known = random.beta(2, 10, (31, DAYS))[courier, day], random.random((31, DAYS))[courier, day] > 0.1
    late = (random.random(rows) < risk(incidents, rate)).astype(float)
    published, midnight = START + slot * 30 * MINUTE, START + day * DAY
    types = [PARCEL_TYPES[int(k)] for k in random.integers(0, 5, rows)]
    return TrainingSet(
        [f"request {n}" for n in range(rows)],
        [f"P{n}" for n in range(rows)],
        RequestBlock(asked, asked + random.choice([6, 8, 10], rows) * HOUR, random.gamma(3, 2, rows), types),
        {Entity.HUB: hub, Entity.COURIER: courier, Entity.ZONE: random.integers(1, 9, rows)},
        {
            "hub_activity_v1": JoinedView(published - 5 * MINUTE, published, np.column_stack([incidents, incidents + 3])),
            "courier_history_v1": JoinedView(midnight, midnight + 30 * MINUTE, np.where(known, rate, np.nan)[:, None]),
        },
        late,
        np.where(random.random(rows) < 0.05, 10.0, 1.0),
        asked + 3 * DAY,
        {},
    )


def publish(runtime: Runtime, data: TrainingSet) -> TrainingSet:
    """Leave in the lake the tables that the set says to come from, so that its snapshots exist and its states can be checked."""
    snapshots = {"gold.labels": put(runtime.lake, SPECS["gold.labels"], [])}
    for view in SERVICE.views:
        log, joined = feature_log(view.name, view.features), data.joined[view.name]
        rows: dict[tuple[int, int], dict[str, object]] = {}
        for key, event_at, available_at, values in zip(data.keys[view.entity], joined.event_at, joined.available_at, joined.values, strict=True):
            state: dict[str, object] = {"key": int(key), "event_at": to_datetime(int(event_at)), "revision": 0, "available_at": to_datetime(int(available_at))}
            rows[int(key), int(available_at)] = state | {
                name: None if np.isnan(value) else float(value) for name, value in zip(view.features, values, strict=True)
            }
        states = TableSpec(f"gold.{view.name}_states", log.schema, log.key, "dbt")
        snapshots[states.name] = put(runtime.lake, states, rows.values())
    return replace(data, snapshots=snapshots)


@pytest.fixture(scope="session")
def data() -> TrainingSet:
    return requests()


@pytest.fixture(scope="session")
def template(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """The database of MLflow takes seconds to create, so it is created once and copied."""
    from atlas.core.control import CONTROL
    from atlas.models.registry import Registry

    home = tmp_path_factory.mktemp("mlflow")
    with open_runtime(profile=Profile.LIGHT, paths=Paths(home)) as runtime:
        CONTROL.create_all(runtime.control)
        Registry(runtime).versions()
    return home / "state" / "mlflow"


@pytest.fixture
def installation(recorded: Runtime, template: Path) -> Runtime:
    shutil.copytree(template, recorded.paths.state / "mlflow")
    return recorded


def alive(runtime: Runtime) -> None:
    """What the publisher leaves in the log of each view when it works."""
    for view in SERVICE.views:
        now = to_datetime(runtime.clock.now())
        put(runtime.lake, feature_log(view.name, view.features), [{"key": 1, "event_at": now, "revision": 0, "available_at": now}])


def serve(runtime: Runtime, data: TrainingSet, recipe: str) -> int:
    """Take a recipe to the service. The gates are not looked at here: they have their own tests."""
    version = register(runtime, train(runtime, recipe, SERVICE, data, SPLIT, 7), actor=ME)
    serving, ledger = champion(runtime), Ledger(runtime)
    report = GateReport(version=version, sha256=ledger.registered(version).sha256, compared_with=serving, results=())
    ledger.add(version, ModelEventKind.VALIDATED, actor=ME, reason="by hand", gate_report=report)
    approve(runtime, version, actor=ME, reason="it is good")
    promote(runtime, version, expect=serving, actor=ME, reason="now")
    return version
