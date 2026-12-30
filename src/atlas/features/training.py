"""Reads ``gold.training_set`` as the arrays that a recipe and the gates understand."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Final

import numpy as np
import pyarrow as pa

from atlas.core.clock import to_datetime
from atlas.core.errors import ConfigurationError, RefusedError
from atlas.core.features import Entity, FeatureView, Instants, JoinedView, RequestBlock, TrainingSet
from atlas.core.lineage import table
from atlas.core.models import Period
from atlas.features.joins import instants, last_state, reals, whole_window
from atlas.modules import Join
from atlas.runtime import Runtime, step

TRAINING_SET: Final = "gold.training_set"
_SCANS: Final = "silver.parcel_scans"


def read(runtime: Runtime, views: Mapping[str, FeatureView], period: Period, join: Join, at: Mapping[str, int] | None) -> TrainingSet:
    snapshots = dict(at) if at is not None else _published(runtime, views)
    if TRAINING_SET not in snapshots:
        raise ConfigurationError(f"which snapshot of {TRAINING_SET} is not said")
    with step(runtime, "features.training_set", inputs=[table(name, snapshot) for name, snapshot in snapshots.items()]) as current:
        where = f"requested_at >= '{to_datetime(period.start).isoformat()}' and requested_at < '{to_datetime(period.end).isoformat()}'"
        rows = runtime.lake.read(TRAINING_SET, at=snapshots[TRAINING_SET], where=where)
        rows = rows.sort_by([("requested_at", "ascending"), ("request_id", "ascending")])  # pyright: ignore[reportUnknownMemberType]
        current.rows, current.detail["join"] = rows.num_rows, join.value
        requested_at = instants(rows["requested_at"])
        keys = {entity: instants(rows[entity.value]) for entity in Entity}
        there = {name: view for name, view in views.items() if f"{name}__event_at" in rows.schema.names}
        if join is Join.VISIBLE:
            joined = {name: _visible(rows, view) for name, view in there.items()}
        else:
            joined = {name: _happened(runtime, view, keys[view.entity], requested_at, snapshots) for name, view in there.items()}
        return TrainingSet(
            [str(name) for name in rows["request_id"].to_pylist()],
            [str(name) for name in rows["parcel_id"].to_pylist()],
            RequestBlock(requested_at, instants(rows["promised_at"]), reals(rows["distance_km"]), [str(kind) for kind in rows["parcel_type"].to_pylist()]),
            keys,
            joined,
            reals(rows["is_late"].cast(pa.int8())),
            reals(rows["weight"]),
            instants(rows["closed_at"]),
            snapshots,
        )


def _published(runtime: Runtime, views: Mapping[str, FeatureView]) -> dict[str, int]:
    known = runtime.lake.names()
    names = [TRAINING_SET, "gold.labels", *(name for name in map(_states, views.values()) if name in known)]
    found: dict[str, int] = {}
    for name in names:
        head = runtime.lake.head(name, "published") if name in known else None
        if head is None:
            raise RefusedError(f"nobody has published {name} yet")
        found[name] = head
    return found


def _states(view: FeatureView) -> str:
    return f"gold.{view.name}_states"


def _visible(rows: pa.Table, view: FeatureView) -> JoinedView:
    values = np.column_stack([reals(rows[view.column(name)]) for name in view.features])
    return JoinedView(instants(rows[f"{view.name}__event_at"]), instants(rows[f"{view.name}__available_at"]), values)


def _happened(runtime: Runtime, view: FeatureView, keys: Instants, requested_at: Instants, snapshots: Mapping[str, int]) -> JoinedView:
    """The mistake of joining by the date of the fact. Each value still says since when it could be read, and that gives it away."""
    if view.source == "gold.windows_live":
        return whole_window(runtime.lake.read(_SCANS, at="published"), keys, requested_at, view.features)
    return last_state(runtime.lake.read(_states(view), at=snapshots[_states(view)]), keys, requested_at, view.features, by="event_at")
