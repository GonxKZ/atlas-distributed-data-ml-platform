"""The same answers through HTTP, and what happens with what should not come in."""

from __future__ import annotations

import time
from collections.abc import Iterator

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import delete

from atlas.core.control import hub_rates
from atlas.core.features import TrainingSet
from atlas.runtime import Runtime
from atlas.serving.api import create_app
from tests.models.conftest import publish, serve

from .conftest import request, written

ADDRESS = "/v1/predictions"


@pytest.fixture
def client(ready: Runtime, monkeypatch: pytest.MonkeyPatch) -> Iterator[TestClient]:
    monkeypatch.setenv("ATLAS_SERVING_REFRESH_SECONDS", "0.05")
    with TestClient(create_app(ready)) as client:
        yield client


def _body(number: int = 1, **changes: object) -> dict[str, object]:
    return request(number).model_dump(mode="json") | changes


def test_an_answer_has_the_shape_of_the_contract(client: TestClient, ready: Runtime) -> None:
    answer = client.post(ADDRESS, json=_body())
    assert answer.status_code == 200
    body = answer.json()
    assert body.pop("prediction_id") == written(ready)[0].prediction_id
    assert body == {"request_id": "request 1", "score": 0.1, "decision": "fallback", "model": "late_delivery", "version": None}
    assert client.post(ADDRESS, json=_body()).json()["prediction_id"] == written(ready)[0].prediction_id
    assert client.post(ADDRESS, json=_body(parcel_id="P000002")).status_code == 409


@pytest.mark.parametrize(
    "changes",
    [
        {"distance_km": -1},
        {"distance_km": "NaN"},
        {"distance_km": 1e9},
        {"hub_id": 0},
        {"hub_id": "1; drop table prediction_outbox"},
        {"request_id": ""},
        {"request_id": "x" * 65},
        {"parcel_id": "P" * 33},
        {"parcel_type": "x" * 33},
        {"promised_at": "2026-06-01T18:00:00"},
        {"promised_at": "tomorrow"},
        {"requested_at": "2026-06-01T18:00:00Z"},
        {"hub_id": None},
    ],
)
def test_a_request_out_of_the_contract_is_refused_and_leaves_nothing(client: TestClient, ready: Runtime, changes: dict[str, object]) -> None:
    assert client.post(ADDRESS, json=_body() | changes).status_code == 422
    assert written(ready) == []


def test_text_that_looks_like_an_order_is_only_text(client: TestClient, ready: Runtime) -> None:
    name = "'; drop table prediction_outbox; --"
    assert client.post(ADDRESS, json=_body(request_id=name)).status_code == 200
    assert client.post(ADDRESS, json=_body(request_id=name)).status_code == 200
    assert [record.request_id for record in written(ready)] == [name]


def test_it_only_says_that_it_is_ready_when_it_can_answer(ready: Runtime) -> None:
    with TestClient(create_app(ready)) as client:
        assert client.get("/health").status_code == 200
        assert (client.get("/ready").status_code, client.get("/ready").json()) == (200, {"version": None})
    with ready.control.begin() as connection:
        connection.execute(delete(hub_rates))
    with TestClient(create_app(ready)) as client:
        assert client.get("/health").status_code == 200
        assert client.get("/ready").status_code == 503
        assert client.post(ADDRESS, json=_body()).status_code == 503


def test_a_new_version_enters_without_a_restart(client: TestClient, ready: Runtime, data: TrainingSet) -> None:
    version, limit = serve(ready, publish(ready, data), "courier_rate"), time.monotonic() + 60
    while client.get("/ready").json()["version"] != version:
        assert time.monotonic() < limit, "it never asked again"
        time.sleep(0.05)
    assert client.post(ADDRESS, json=_body()).json()["version"] == version


def test_nothing_is_brought_from_another_site(client: TestClient) -> None:
    """The page of documentation of FastAPI loads its scripts from a public network."""
    assert client.get("/docs").status_code == 404
    assert client.get("/redoc").status_code == 404
    assert ADDRESS in client.get("/openapi.json").json()["paths"]
