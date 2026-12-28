"""The online store of the light profile gives back what the publisher wrote, also to several threads at once."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import numpy as np
import pytest

from atlas.core.clock import HOUR
from atlas.core.features import MISSING, Entity, PublishedState
from atlas.features.api import services, views
from atlas.features.online import FeastStore

T0 = 1_780_000_000_123_457
HUBS, COURIERS = views()["hub_activity_v1"], views()["courier_history_v1"]


def _hub(key: int, incidents: float | None, event_at: int = T0) -> PublishedState:
    return PublishedState(key, event_at, 14, (incidents, float(key)), event_at + 5)


@pytest.fixture(scope="module")
def store(tmp_path_factory: pytest.TempPathFactory) -> FeastStore:
    store = FeastStore(tmp_path_factory.mktemp("online"))
    store.write(HUBS, [_hub(key, float(10 * key)) for key in range(1, 9)])
    return store


def test_a_state_comes_back_to_the_microsecond(store: FeastStore) -> None:
    assert store.read(HUBS, [3, 99]) == {3: _hub(3, 30.0), 99: None}
    assert store.read(COURIERS, [1]) == {1: None}
    assert store.read(HUBS, []) == {}


def test_the_store_keeps_what_it_is_told_and_does_not_decide(store: FeastStore) -> None:
    older = _hub(8, None, T0 - HOUR)
    store.write(HUBS, [older])
    assert store.read(HUBS, [8]) == {8: older}
    store.write(HUBS, [])


def test_a_request_gets_every_view_in_one_call(store: FeastStore) -> None:
    store.write(COURIERS, [PublishedState(87, T0, 0, (0.25,), T0 + 9)])
    service = services()["late_delivery_v1"]
    joined = store.join(service, {Entity.HUB: 2, Entity.COURIER: 87, Entity.ZONE: 5})
    assert list(joined) == ["hub_activity_v1", "courier_history_v1"]
    assert joined["hub_activity_v1"].values.tolist() == [[20.0, 2.0]]
    assert (joined["courier_history_v1"].event_at.tolist(), joined["courier_history_v1"].available_at.tolist()) == ([T0], [T0 + 9])
    nobody = store.join(service, {Entity.HUB: 77, Entity.COURIER: 87})["hub_activity_v1"]
    assert nobody.event_at.tolist() == nobody.available_at.tolist() == [MISSING]
    assert np.isnan(nobody.values).all()


def test_several_threads_get_their_own_keys(store: FeastStore) -> None:
    service = services()["late_delivery_v1"]

    def ask(turn: int) -> tuple[float, float]:
        hub = turn % 7 + 1
        return float(10 * hub), float(store.join(service, {Entity.HUB: hub, Entity.COURIER: 1})["hub_activity_v1"].values[0, 0])

    with ThreadPoolExecutor(4) as threads:
        answers = list(threads.map(ask, range(40)))
    assert all(expected == got for expected, got in answers)


def test_another_process_finds_what_the_last_one_left(tmp_path: Path) -> None:
    FeastStore(tmp_path).write(HUBS, [_hub(1, 3.0)])
    assert FeastStore(tmp_path).read(HUBS, [1]) == {1: _hub(1, 3.0)}


def test_the_first_service_asks_for_what_a_model_needs() -> None:
    assert services()["late_delivery_v1"].columns == (
        "distance_km",
        "local_hour",
        "weekday",
        "hours_to_promise",
        "parcel_type",
        "hub_activity_v1__incidents",
        "hub_activity_v1__loaded",
        "courier_history_v1__late_rate_28d",
    )
