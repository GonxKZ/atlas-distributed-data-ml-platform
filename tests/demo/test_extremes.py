"""Whatever a door lets in has to reach a night that is published: one row out of place must not stop all the others.

Each odd value travels alone, in a row where the rest is in order. The doors refuse most of them, and what they accept is
followed until Gold.
"""

from __future__ import annotations

import csv
import json
import math
from collections.abc import Iterable, Mapping, Sequence
from datetime import date, datetime
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import Column, DateTime, Float, Integer, MetaData, String, Table, create_engine

from atlas.core.addresses import sqlite
from atlas.core.clock import DAY, HOUR, MINUTE, ManualClock, to_datetime, utc_day
from atlas.core.contracts import read_contract
from atlas.core.control import decision_costs, hub_rates
from atlas.core.events import SCANS, Scan, ScanType
from atlas.core.predictions import ParcelType, PredictionRequest
from atlas.events.api import light_stream
from atlas.features.api import open_publisher
from atlas.ingestion.api import ingest, sources
from atlas.lake.api import PUBLISHED, migrate
from atlas.modules import Stage
from atlas.runtime import Runtime
from atlas.serving.api import create_app
from atlas.transforms.api import publish_gold, transform
from tests.conftest import MIDNIGHT
from tests.messages import wide

CLOSED = MIDNIGHT + 4 * DAY
"""Everything is loaded at ``MIDNIGHT``, so its labels are closed by the night that is published, which is this one."""
BEFORE = to_datetime(MIDNIGHT - 200 * DAY)
PROMISED = to_datetime(MIDNIGHT + 8 * HOUR)

NUMBERS = (-1, 0, 1, (1 << 31) - 1, 1 << 31, (1 << 63) - 1)
REALS = (-1.0, 0.0, 200.0, 1e308, math.nan, math.inf)
KINDS = (*(kind.value for kind in ParcelType), "Small", "unheard of")
TEXTS = ("", " ", "\0", "ñ" * 32, "loading order-0", "'; drop table orders; --", "x" * 64, "x" * 65)
NAMES = tuple(text for text in TEXTS if 1 <= len(text) <= 32)
"""The ones that an order can have. A loading without an order is another thing: the night does stop if there are many."""
MOMENTS = (
    datetime.fromisoformat("0001-01-01T00:00:00Z"),
    *map(to_datetime, (0, MIDNIGHT - 366 * DAY, MIDNIGHT - 180 * DAY, MIDNIGHT + 5 * MINUTE, CLOSED)),
    datetime.fromisoformat("9999-12-31T23:59:59.999999Z"),
)
DAYS = (date.min, date(1970, 1, 1), utc_day(CLOSED), date.max)

ORDERS: Mapping[str, Iterable[object]] = {
    **dict.fromkeys(("hub_id", "courier_id", "zone_id"), NUMBERS),
    **dict.fromkeys(("promised_at", "created_at", "updated_at"), MOMENTS),
    "parcel_id": TEXTS,
    "parcel_type": KINDS,
    "distance_km": REALS,
}
RATES: Mapping[str, Iterable[object]] = {
    **dict.fromkeys(("delivery_price", "late_penalty", "reassign_cost"), REALS),
    "parcel_type": KINDS,
    "valid_from": DAYS,
}
HISTORY: Mapping[str, Iterable[object]] = {
    **dict.fromkeys(("scan_id", "device_id"), TEXTS),
    **dict.fromkeys(("scanned_at", "uploaded_at"), MOMENTS),
    "scan_type": (*ScanType, "lost"),
    "depot_id": NUMBERS,
    "driver_id": (*NUMBERS, None),
    "package_id": (*NAMES, None),
}
MESSAGES: Mapping[str, Iterable[object]] = {
    **dict.fromkeys(("event_id", "scanner_id"), TEXTS),
    "event_time": MOMENTS,
    "event_type": (*ScanType, "lost"),
    "hub_id": NUMBERS,
    "courier_id": (*NUMBERS, None),
    "parcel_id": (*NAMES, None),
}
REQUESTS: Mapping[str, Iterable[object]] = {
    **dict.fromkeys(("hub_id", "courier_id", "zone_id"), NUMBERS),
    **dict.fromkeys(("request_id", "parcel_id"), (*TEXTS, "\ud800")),
    "parcel_type": (*KINDS, "\ud800"),
    "distance_km": REALS,
    "promised_at": (*(moment.isoformat() for moment in MOMENTS), "0001-01-01T00:00:00+12:00", "9999-12-31T23:59:59.999999-12:00", "2026-06-01", 0, 1 << 62),
}


def _alone(fields: Mapping[str, Iterable[object]]) -> list[dict[str, object]]:
    return [{name: value} for name, values in fields.items() for value in values]


ORDER, SENT, UPLOADED, ASKED = _alone(ORDERS), _alone(MESSAGES), _alone(HISTORY), _alone(REQUESTS)
PARCELS = {name: [f"{name}-{number}" for number in range(len(rows))] for name, rows in (("order", ORDER), ("sent", SENT), ("old", UPLOADED), ("asked", ASKED))}


def test_there_is_an_odd_value_for_each_field() -> None:
    """A new field has to come here, so that its extremes are followed too."""
    for source, fields in (("orders", ORDERS), ("rates", RATES), ("scan_history", HISTORY)):
        assert fields.keys() == {column.name for column in read_contract(source).columns}, source
    assert MESSAGES.keys() == set(Scan.__slots__)
    assert REQUESTS.keys() == PredictionRequest.model_fields.keys()


def _leave_the_orders(runtime: Runtime) -> int:
    """One in order for each parcel, and after it the odd version of some of them. Those with a later date are not shown yet."""
    dates = {"promised_at": PROMISED, "created_at": BEFORE, "updated_at": BEFORE}
    usual = {"hub_id": 1, "courier_id": 1, "zone_id": 1, "parcel_type": "small", "distance_km": 5.0, **dates}
    rows = [usual | {"parcel_id": name} for names in PARCELS.values() for name in names]
    rows += [usual | {"parcel_id": name, "updated_at": to_datetime(MIDNIGHT - HOUR)} | odd for name, odd in zip(PARCELS["order"], ORDER, strict=True)]
    kinds = {str: String, int: Integer, float: Float, datetime: DateTime}
    engine = create_engine(sqlite(runtime.paths.feed / "company.db"))
    table = Table("orders", MetaData(), *(Column(name, kinds[type(value)]) for name, value in (usual | {"parcel_id": ""}).items()))
    table.create(engine)
    with engine.begin() as connection:
        connection.execute(table.insert(), rows)
    engine.dispose()
    return len(rows) - sum(moment > to_datetime(MIDNIGHT) for moment in MOMENTS)


def _leave_the_files(runtime: Runtime) -> None:
    usual = {"parcel_type": "small", "valid_from": BEFORE.date(), "delivery_price": 4.5, "late_penalty": 10.0, "reassign_cost": 2.0}
    for folder in ("rates", "scan_history"):
        (runtime.paths.feed / folder).mkdir()
    with (runtime.paths.feed / "rates" / "rates.csv").open("w", encoding="utf-8", newline="") as file:
        writer = csv.DictWriter(file, list(usual), delimiter=";")
        writer.writeheader()
        writer.writerows([usual | {"parcel_type": kind.value} for kind in ParcelType])
        writer.writerows([usual | {"valid_from": utc_day(MIDNIGHT)} | odd for odd in _alone(RATES)])
    at = to_datetime(MIDNIGHT)
    scan = {"scan_type": "loaded", "scanned_at": at, "depot_id": 1, "device_id": "S1", "driver_id": 1, "uploaded_at": at}
    rows = [scan | {"scan_id": name, "package_id": name} | odd for name, odd in zip(PARCELS["old"], UPLOADED, strict=True)]
    pq.write_table(pa.Table.from_pylist(rows), runtime.paths.feed / "scan_history" / "all.parquet")  # pyright: ignore[reportUnknownMemberType]


def _send(runtime: Runtime, payloads: Sequence[bytes]) -> None:
    for payload in payloads:
        runtime.events.send(SCANS, 1, b"1", payload, {})
    runtime.events.flush(30)
    stream = light_stream(runtime)
    assert (stream.run_once().read, stream.run_once().read) == (len(payloads), 0), "the stream has gone past all of them"


def _ask(runtime: Runtime) -> int:
    """How many got an answer. The others are told why not, and none of them breaks the service."""
    usual: dict[str, Any] = {"hub_id": 1, "courier_id": 1, "zone_id": 1, "distance_km": 5.0, "parcel_type": "small"}
    usual["promised_at"] = PROMISED.isoformat()
    codes: list[int] = []
    with TestClient(create_app(runtime)) as client:
        for name, odd in zip(PARCELS["asked"], ASKED, strict=True):
            body = json.dumps(usual | {"request_id": name, "parcel_id": name} | odd)
            codes.append(client.post("/v1/predictions", content=body, headers={"content-type": "application/json"}).status_code)
    assert set(codes) == {200, 422}
    return codes.count(200)


def test_nothing_that_is_accepted_stops_a_night(runtime: Runtime, clock: ManualClock, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ATLAS_INGESTION_REJECTED_SHARE", "1")
    migrate(runtime)
    runtime.paths.feed.mkdir(parents=True, exist_ok=True)
    shown = _leave_the_orders(runtime)
    _leave_the_files(runtime)
    loaded = {name: ingest(runtime, name) for name in sources()}
    assert {name: report.rows + report.rejected for name, report in loaded.items()} == {
        "orders": shown,
        "rates": len(ParcelType) + len(_alone(RATES)),
        "scan_history": len(UPLOADED),
    }
    assert all(report.rejected for report in loaded.values()), "some of them have to be out of the contract"

    now = to_datetime(clock.now())
    with runtime.control.begin() as connection:
        connection.execute(hub_rates.insert(), [{"hub_id": 1, "late_rate": 0.1, "updated_at": now}])
        connection.execute(decision_costs.insert(), [{"parcel_type": "small", "late_penalty": 10.0, "reassign_cost": 2.0, "updated_at": now}])
    answered = _ask(runtime)
    loadings = {name: Scan(f"loaded {name}", ScanType.LOADED, MIDNIGHT, 1, "S1", 1, name) for kind in ("order", "asked", "sent") for name in PARCELS[kind]}
    odd = dict(zip(PARCELS["sent"], SENT, strict=True))
    _send(runtime, [wide(scan, **odd.get(name, {})) for name, scan in loadings.items()])
    clock.advance_to(MIDNIGHT + 4 * HOUR)
    everybody = [*NAMES, *(name for names in PARCELS.values() for name in names)]
    _send(runtime, [wide(Scan(f"delivered {name}", ScanType.DELIVERED, clock.now(), 1, "S1", 1, name)) for name in everybody])
    with open_publisher(runtime) as publisher:
        assert publisher.run_once().predictions == answered

    clock.advance_to(CLOSED)
    report = transform(runtime, Stage.FACTS, utc_day(CLOSED - DAY))
    assert [check for check in report.checks if check.blocking and not check.passed] == []
    publish_gold(runtime, Stage.FACTS, utc_day(CLOSED - DAY))
    assert runtime.lake.read("gold.labels", at=PUBLISHED).num_rows > len(ORDER)
    nights = {row["event_at"] for row in runtime.lake.read("gold.courier_daily", at=PUBLISHED).to_pylist()}
    assert min(nights) > to_datetime(MIDNIGHT - 180 * DAY), "the oldest reading that is admitted says how many nights there are"
