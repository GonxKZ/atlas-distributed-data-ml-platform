"""Compares what the service received with what the log says that could be read at that moment.

Both sides come from the same rows, so a difference is always a fault of somebody, and its class says of whom. The
features that come from the request alone are not compared here yet.
"""

from __future__ import annotations

import hashlib
from collections import Counter
from collections.abc import Mapping, Sequence
from datetime import date
from typing import Any, Final

import numpy as np
from sqlalchemy import delete, insert

from atlas.core.clock import DAY, SECOND, Micros, from_datetime, midnight, to_datetime
from atlas.core.control import parity_daily
from atlas.core.features import MISSING, FeatureService, FeatureView
from atlas.core.lineage import control, table
from atlas.features.joins import last_state
from atlas.modules import ParityReport
from atlas.runtime import Runtime, step

SAMPLE: Final = 0.2
"""Part of the parcels that is compared. Their code decides, so all the requests of a parcel go together."""
MARGIN: Final = 5 * SECOND
"""A request and a publication this close may have crossed on the way."""
TOLERANCE: Final = 1e-9
CLASSES: Final = ("equal", "race", "stale_online", "missing_online", "extra_online", "value_differs")

type _Row = Mapping[str, Any]


def in_sample(parcel_id: str) -> bool:
    draw = int.from_bytes(hashlib.sha256(f"parity {parcel_id}".encode()).digest()[:8], "big")
    return draw < SAMPLE * 2**64


def compare(runtime: Runtime, services: Mapping[str, FeatureService], day: date) -> ParityReport:
    head = runtime.lake.head("gold.predictions")
    with step(runtime, "features.parity", partition=str(day), inputs=[table("gold.predictions", head)], outputs=[control(parity_daily.name)]) as current:
        start = midnight(day)
        where = f"requested_at >= '{to_datetime(start).isoformat()}' and requested_at < '{to_datetime(start + DAY).isoformat()}'"
        columns = ["parcel_id", "hub_id", "courier_id", "zone_id", "requested_at", "feature_service"]
        columns += ["joined_values", "joined_event_at", "joined_available_at"]
        rows = runtime.lake.read("gold.predictions", at=head, columns=columns, where=where).to_pylist()
        answered = [row for row in rows if row["joined_available_at"] and in_sample(row["parcel_id"])]
        counts: dict[tuple[str, str], Counter[str]] = {}
        for name in sorted({row["feature_service"] for row in answered}):
            asked = [row for row in answered if row["feature_service"] == name]
            for view in services[name].views:
                current.inputs.append(table(view.log, runtime.lake.head(view.log)))
                counts |= {(name, view.column(feature)): count for feature, count in _view(runtime, view, asked).items()}
        _save(runtime, day, counts)
        total = sum(counts.values(), Counter[str]())
        current.rows, current.detail = total.total(), {name: total[name] for name in CLASSES}
        return ParityReport(day, total.total(), {name: total[name] for name in CLASSES})


def _view(runtime: Runtime, view: FeatureView, asked: Sequence[_Row]) -> dict[str, Counter[str]]:
    at = np.array([from_datetime(row["requested_at"]) for row in asked], dtype=np.int64)
    keys = np.array([row[view.entity.value] for row in asked], dtype=np.int64)
    logged = last_state(runtime.lake.read(view.log), keys, at, view.features, by="available_at")
    stamps = [dict(row["joined_available_at"])[view.name] for row in asked]
    counts: dict[str, Counter[str]] = {}
    for position, feature in enumerate(view.features):
        served = [dict(row["joined_values"])[view.column(feature)] for row in asked]
        pairs = zip(served, stamps, logged.values[:, position].tolist(), logged.available_at.tolist(), at.tolist(), strict=True)
        counts[feature] = Counter(
            _class_of(value, stamp and from_datetime(stamp), None if np.isnan(real) else real, None if known == MISSING else known, moment)
            for value, stamp, real, known, moment in pairs
        )
    return counts


def _class_of(served: float | None, served_at: Micros | None, logged: float | None, logged_at: Micros | None, requested_at: Micros) -> str:
    if served == logged or (served is not None and logged is not None and abs(served - logged) <= TOLERANCE * max(1.0, abs(logged))):
        return "equal"
    if served_at is None:
        return "missing_online"
    if served_at == logged_at:
        return "value_differs"
    if logged_at is not None and served_at < logged_at:
        return "race" if requested_at - logged_at < MARGIN else "stale_online"
    # It was served something that the log did not have: it entered a moment after the request, or nobody wrote it down.
    return "race" if 0 < served_at - requested_at < MARGIN else "extra_online"


def _save(runtime: Runtime, day: date, counts: Mapping[tuple[str, str], Counter[str]]) -> None:
    now = to_datetime(runtime.clock.now())
    rows = [
        {"day": day, "feature_service": service, "feature": feature, "compared": count.total(), "at": now} | {name: count[name] for name in CLASSES}
        for (service, feature), count in counts.items()
    ]
    with runtime.control.begin() as connection:
        connection.execute(delete(parity_daily).where(parity_daily.c.day == day))
        if rows:
            connection.execute(insert(parity_daily), rows)
