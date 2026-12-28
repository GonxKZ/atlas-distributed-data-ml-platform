"""What the company shows of its world: a database, two folders of files, and the readings that its gateways send.

The defects of the stream are extra messages, so that no true reading is missing: a repeated one, one with the clock
days ahead and one that was cut on the way. The id of a reading says which ones it gets, and the same world always has the
same defects. ``loaded``, ``incident`` and ``delivered`` are the only types that this company scans, apart from heartbeats.
"""

from __future__ import annotations

import csv
import json
import os
from collections.abc import Iterator, Sequence
from dataclasses import asdict, replace
from typing import Final

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from sqlalchemy import Column, Float, Integer, MetaData, String, Table, create_engine, insert

from atlas.core.addresses import sqlite
from atlas.core.clock import DAY, HOUR, Micros, to_datetime, utc_day
from atlas.core.control import Instant
from atlas.core.errors import ConfigurationError
from atlas.core.events import PARTITIONS, SCANS, Scan, ScanType
from atlas.core.features import Floats, Instants
from atlas.core.keys import natural_event_id
from atlas.core.ports import EventLog
from atlas.core.predictions import Decision, Prediction, PredictionRequest
from atlas.core.settings import Paths
from atlas.core.tables import INSTANT, columns
from atlas.events.api import encode
from atlas.modules import WorldSpec
from atlas.simulator.world import HUBS, PARCEL_TYPES, World

_RATES: Final = {
    "delivery_price": (4.5, 6.0, 9.0, 16.0, 40.0),
    "late_penalty": (6.0, 9.0, 14.0, 28.0, 75.0),
    "reassign_cost": (2.4, 3.2, 4.5, 8.0, 20.0),
}
"""By parcel type. Everything goes up by 3 % in the middle of the period."""
_NEW_NAMES: Final = {"late_penalty": "delay_penalty"}
"""How the second file of rates calls a column."""
_OLD_NAMES: Final = columns(
    ("scan_id", pa.string()),
    ("scan_type", pa.string()),
    ("scanned_at", INSTANT),
    ("depot_id", pa.int32()),
    ("device_id", pa.string()),
    ("driver_id", pa.int32(), True),
    ("package_id", pa.string(), True),
    ("uploaded_at", INSTANT),
)
"""Columns of the readings from before the platform."""

_COMPANY: Final = MetaData()
_ORDERS: Final = Table(
    "orders",
    _COMPANY,
    Column("parcel_id", String(32), primary_key=True),
    Column("hub_id", Integer, nullable=False),
    Column("courier_id", Integer, nullable=False),
    Column("zone_id", Integer, nullable=False),
    Column("parcel_type", String(32), nullable=False),
    Column("distance_km", Float, nullable=False),
    Column("promised_at", Instant, nullable=False),
    Column("created_at", Instant, nullable=False),
    Column("updated_at", Instant, nullable=False, index=True),
)


class SimulatedCompany:
    def __init__(self, spec: WorldSpec, world: World, paths: Paths) -> None:
        self._spec, self._world, self._feed, self._truth = spec, world, paths.feed, paths.home / "truth"
        self._index = {name: i for i, name in enumerate(world.parcels.names)}
        self._late = world.parcels.late.copy()
        self._asked: dict[str, int] = {}
        self._asked_until = self._sent_until = spec.live_from - 1
        self._again: list[tuple[int, bytes]] = []
        """Messages whose acknowledgement the gateway did not see. They go again with the next ones."""
        self._claim_folder()
        self._database = create_engine(sqlite(self._feed / "company.db"))
        _COMPANY.create_all(self._database)
        self._versions, self._shown = _versions(world), 0
        self._write_history()

    def close(self) -> None:
        self._database.dispose()

    def advance(self, events: EventLog, instant: Micros) -> int:
        self._show_orders(instant)
        self._show_rates(instant)
        return self._send(events, instant)

    def requests_until(self, instant: Micros) -> Iterator[tuple[Micros, PredictionRequest]]:
        parcels = self._world.parcels
        for i in np.flatnonzero((parcels.loaded_at > self._asked_until) & (parcels.loaded_at <= instant)).tolist():
            moment = int(parcels.loaded_at[i])
            known = parcels.distance_km if 0 < parcels.corrected_at[i] <= moment else parcels.first_distance_km
            request = PredictionRequest(
                request_id=natural_event_id("company", "prediction", parcels.names[i], "1"),
                parcel_id=parcels.names[i],
                hub_id=int(parcels.hub[i]),
                courier_id=int(parcels.courier[i]),
                zone_id=int(parcels.zone[i]),
                distance_km=float(known[i]),
                parcel_type=PARCEL_TYPES[int(parcels.kind[i])],
                promised_at=to_datetime(int(parcels.promised_at[i])),
            )
            self._asked[request.request_id] = i
            self._asked_until = moment
            yield moment, request
        self._asked_until = instant

    def obey(self, prediction: Prediction) -> None:
        if prediction.decision is Decision.REASSIGN:
            self._late[self._asked[prediction.request_id]] = False

    def risk(self, parcel_ids: Sequence[str]) -> Floats:
        return self._world.parcels.risk[[self._index[name] for name in parcel_ids]]

    def _claim_folder(self) -> None:
        """Write the truth of this world, and refuse to mix it with what another one left."""
        for folder in (self._truth, self._feed / "rates", self._feed / "scan_history"):
            folder.mkdir(parents=True, exist_ok=True)
        note, mine = self._truth / "world.json", json.dumps(asdict(self._spec), indent=2)
        if note.is_file() and note.read_text(encoding="utf-8") != mine:
            raise ConfigurationError(f"{self._truth.parent} has the sources of another world: start with an empty folder")
        note.write_text(mine, encoding="utf-8")
        parcels = self._world.parcels
        truth = pa.table({"parcel_id": list(parcels.names), "risk": parcels.risk, "late": parcels.late})
        pq.write_table(truth, self._truth / "parcels.parquet")  # pyright: ignore[reportUnknownMemberType]

    def _show_orders(self, instant: Micros) -> None:
        """The database of the company forgets the previous version of an order as soon as there is another."""
        parcels, (visible_at, index, corrected) = self._world.parcels, self._versions
        until = int(np.searchsorted(visible_at, instant, side="right"))
        rows: dict[int, dict[str, object]] = {}
        for i, second in zip(index[self._shown : until].tolist(), corrected[self._shown : until].tolist(), strict=True):
            rows[i] = {
                "parcel_id": parcels.names[i],
                "hub_id": int(parcels.hub[i]),
                "courier_id": int(parcels.courier[i]),
                "zone_id": int(parcels.zone[i]),
                "parcel_type": PARCEL_TYPES[int(parcels.kind[i])],
                "distance_km": float((parcels.distance_km if second else parcels.first_distance_km)[i]),
                "promised_at": to_datetime(int(parcels.promised_at[i])),
                "created_at": to_datetime(int(parcels.created_at[i])),
                "updated_at": to_datetime(int((parcels.corrected_at if second else parcels.created_at)[i])),
            }
        if rows:
            with self._database.begin() as connection:
                connection.execute(insert(_ORDERS).prefix_with("OR REPLACE"), list(rows.values()))
        self._shown = max(self._shown, until)

    def _show_rates(self, instant: Micros) -> None:
        """One file per price list, the day before it starts to apply. They come from a spreadsheet, with decimal commas."""
        middle = self._spec.start + self._spec.days // 2 * DAY
        for since, rise, names in ((self._spec.start, 1.0, {}), (middle, 1.03, _NEW_NAMES)):
            path = self._feed / "rates" / f"rates-{utc_day(since)}.csv"
            if path.exists() or (instant < since - DAY and since != self._spec.start):
                continue
            draft = path.with_suffix(".part")
            with draft.open("w", encoding="utf-8", newline="") as file:
                writer = csv.writer(file, delimiter=";")
                writer.writerow(["parcel_type", "valid_from", *(names.get(name, name) for name in _RATES)])
                for number, kind in enumerate(PARCEL_TYPES):
                    writer.writerow([kind, utc_day(since), *(f"{prices[number] * rise:.2f}".replace(".", ",") for prices in _RATES.values())])
            draft.replace(path)

    def _write_history(self) -> None:
        """One file per week of uploads."""
        weeks: dict[int, list[dict[str, object]]] = {}
        for uploaded_at, scan in self._readings(-(1 << 62), self._spec.live_from - 1):
            values = (scan.event_id, scan.event_type.value, scan.event_time, scan.hub_id, scan.scanner_id, scan.courier_id, scan.parcel_id, uploaded_at)
            weeks.setdefault((uploaded_at - self._spec.start) // (7 * DAY), []).append(dict(zip(_OLD_NAMES.names, values, strict=True)))
        for week, rows in weeks.items():
            path = self._feed / "scan_history" / f"{utc_day(self._spec.start + week * 7 * DAY)}.parquet"
            pq.write_table(pa.Table.from_pylist(rows, schema=_OLD_NAMES), path)  # pyright: ignore[reportUnknownMemberType]

    def _send(self, events: EventLog, instant: Micros) -> int:
        readings = self._readings(self._sent_until, instant)
        messages, self._again = self._again, []
        for uploaded_at, scan in readings:
            message = (scan.hub_id, encode(scan))
            messages.append(message)
            luck = int(scan.event_id[:8], 16) % 1000
            if luck < 20:
                self._again.append(message)
            elif luck < 23:
                messages.append((scan.hub_id, encode(replace(scan, event_id=_twin(scan, "ahead"), event_time=uploaded_at + DAY + luck * HOUR))))
            elif luck < 26:
                messages.append((scan.hub_id, encode(replace(scan, event_id=_twin(scan, "cut")))[:-9]))
        messages += [(scan.hub_id, encode(scan)) for scan in self._beats(self._sent_until, instant)]
        for hub, payload in messages:
            events.send(SCANS, hub % PARTITIONS, str(hub).encode(), payload, {})
        events.flush(30)
        self._sent_until = max(self._sent_until, instant)
        with (self._truth / "sent.jsonl").open("a", encoding="utf-8") as file:
            for uploaded_at, scan in readings:
                file.write(json.dumps({"event_id": scan.event_id, "event_type": scan.event_type, "event_time": scan.event_time, "uploaded_at": uploaded_at}))
                file.write(os.linesep)
        return len(messages)

    def _readings(self, after: Micros, until: Micros) -> list[tuple[Micros, Scan]]:
        """Readings uploaded after an instant and up to another, in the order of upload."""
        world, parcels = self._world, self._world.parcels
        arrives_at = np.where(self._late, parcels.arrives_late_at, parcels.arrives_on_time_at)
        found: list[tuple[Micros, Scan]] = []

        def chosen(uploaded_at: Instants) -> list[int]:
            return np.flatnonzero((uploaded_at > after) & (uploaded_at <= until)).tolist()

        def reading(
            uploaded_at: Instants, kind: ScanType, i: int, happened_at: Instants, hub: int, courier: int | None = None, parcel: str | None = None
        ) -> None:
            event_id = natural_event_id("gateway", kind.value, parcel or f"{self._spec.seed}/{i}", "1")
            found.append((int(uploaded_at[i]), Scan(event_id, kind, int(happened_at[i]), hub, f"H{hub:02d}-S{i % 4 + 1}", courier, parcel)))

        for i in chosen(world.incidents.uploaded_at):
            reading(world.incidents.uploaded_at, ScanType.INCIDENT, i, world.incidents.happened_at, int(world.incidents.hub[i]))
        for kind, happened_at, delay in (
            (ScanType.LOADED, parcels.loaded_at, parcels.loading_upload),
            (ScanType.DELIVERED, arrives_at, parcels.arrival_upload),
        ):
            uploaded_at = happened_at + delay
            for i in chosen(uploaded_at):
                reading(uploaded_at, kind, i, happened_at, int(parcels.hub[i]), int(parcels.courier[i]), parcels.names[i])
        return sorted(found, key=lambda item: (item[0], item[1].event_id))

    def _beats(self, after: Micros, until: Micros) -> Iterator[Scan]:
        beat = self._spec.beat
        if beat is not None:
            for instant in range(after // beat * beat + beat, until + 1, beat):
                for hub in range(1, HUBS + 1):
                    yield Scan(f"beat-{hub}-{instant}", ScanType.HEARTBEAT, instant, hub, f"H{hub:02d}-gateway")


def _twin(scan: Scan, defect: str) -> str:
    return natural_event_id("gateway", defect, scan.event_id, "1")


def _versions(world: World) -> tuple[Instants, Instants, Instants]:
    """When every version of an order can be seen, of which parcel it is, and whether it is the corrected one."""
    parcels = world.parcels
    corrected = np.flatnonzero(parcels.corrected_at)
    index = np.concatenate([np.arange(len(parcels.names)), corrected])
    second = np.concatenate([np.zeros(len(parcels.names), np.int64), np.ones(len(corrected), np.int64)])
    visible_at = np.where(second == 1, parcels.corrected_at[index], parcels.created_at[index]) + parcels.visible_after[index]
    order = np.lexsort((second, visible_at))
    return visible_at[order], index[order], second[order]
