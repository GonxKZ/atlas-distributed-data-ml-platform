"""Follows one prediction back: its model, what that model was trained with, and the messages behind each value."""

from __future__ import annotations

from typing import Any, Final
from uuid import UUID

from sqlalchemy import select

from atlas.core.clock import Micros, from_datetime, to_datetime
from atlas.core.control import model_events
from atlas.core.errors import ConfigurationError
from atlas.core.events import Position, Scan, ScanType
from atlas.core.features import FeatureView
from atlas.core.lineage import table
from atlas.core.models import ModelEventKind
from atlas.core.predictions import PredictionRecord, read_records
from atlas.core.windows import WindowPolicy
from atlas.features.api import services
from atlas.modules import Trace, TracedReading, TracedValue
from atlas.runtime import Runtime

_WINDOWS: Final = "gold.windows_live"
_COUNTED: Final = {"incidents": ScanType.INCIDENT, "loaded": ScanType.LOADED}
"""The readings that each count of a window is made of."""


def follow(runtime: Runtime, prediction_id: str) -> Trace:
    record = _prediction(runtime, prediction_id)
    recipe, commit, snapshots = _origin(runtime, record)
    views = services()[record.feature_service].views if record.feature_service else ()
    return Trace(record, recipe, commit, snapshots, tuple(value for view in views for value in _values(runtime, view, record)))


def _prediction(runtime: Runtime, prediction_id: str) -> PredictionRecord:
    try:
        known = UUID(prediction_id)  # it comes from a person and ends in a filter
    except ValueError:
        raise ConfigurationError(f"{prediction_id!r} is not the id of a prediction") from None
    found = read_records(runtime.lake.read("gold.predictions", where=f"prediction_id = '{known}'"))
    if not found:
        raise ConfigurationError(f"no prediction in gold.predictions is called {known}. The last ones arrive with the next publication")
    return found[0]


def _origin(runtime: Runtime, record: PredictionRecord) -> tuple[str | None, str | None, dict[str, int]]:
    """Recipe, commit and tables of the version that answered."""
    line = select(model_events).where(
        model_events.c.model == record.model_name,
        model_events.c.version == record.model_version,
        model_events.c.event == ModelEventKind.REGISTERED.value,
    )
    with runtime.control.connect() as connection:
        found = connection.execute(line).first()
    return (None, None, {}) if found is None else (found.recipe, found.git_commit, found.training_snapshots or {})


def _values(runtime: Runtime, view: FeatureView, record: PredictionRecord) -> list[TracedValue]:
    happened, readable = record.joined_event_at[view.name], record.joined_available_at[view.name]
    key: int = getattr(record, view.entity.value)
    revision, readings = None, dict[str, tuple[TracedReading, ...]]()
    if happened is not None and readable is not None:
        where = f"key = {key} and available_at = '{to_datetime(readable).isoformat()}'"
        states = runtime.lake.read(view.log, columns=["revision"], where=where).to_pylist()
        revision = states[0]["revision"] if states else None
        if view.source == _WINDOWS:
            readings = _readings(runtime, key, happened, readable)
    return [
        TracedValue(
            column=view.column(name),
            value=record.joined_values[view.column(name)],
            event_at=happened,
            available_at=readable,
            revision=revision,
            source=table(view.source),
            readings=readings.get(name, ()),
        )
        for name in view.features
    ]


def _readings(runtime: Runtime, hub: int, end: Micros, readable: Micros) -> dict[str, tuple[TracedReading, ...]]:
    """What had arrived of the window of a hub when it was published, by the count that each reading moved."""
    begin, limit, last = (to_datetime(instant).isoformat() for instant in (end - WindowPolicy().size, end, readable))
    where = f"hub_id = {hub} and event_time >= '{begin}' and event_time < '{limit}' and kafka_time <= '{last}'"
    rows = runtime.lake.read("staging.parcel_scans", where=where).to_pylist()
    payloads = _payloads(runtime, {_position(row) for row in rows})
    found = sorted(rows, key=lambda row: (row["event_time"], row["offset"]))
    return {
        name: tuple(TracedReading(_position(row), payloads[_position(row)], _scan(row)) for row in found if row["event_type"] == kind.value)
        for name, kind in _COUNTED.items()
    }


def _payloads(runtime: Runtime, positions: set[Position]) -> dict[Position, bytes]:
    """The bytes of some messages, looked for by number: their ids were written by whoever sent them."""
    found: dict[Position, bytes] = {}
    for partition in {position.partition for position in positions}:
        offsets = [position.offset for position in positions if position.partition == partition]
        where = f"partition = {partition} and offset >= {min(offsets)} and offset <= {max(offsets)}"
        rows = runtime.lake.read("bronze.events", columns=["topic", "partition", "offset", "payload"], where=where).to_pylist()
        found |= {_position(row): row["payload"] for row in rows if _position(row) in positions}
    return found


def _position(row: dict[str, Any]) -> Position:
    return Position(row["topic"], row["partition"], row["offset"])


def _scan(row: dict[str, Any]) -> Scan:
    fields: dict[str, Any] = {name: row[name] for name in Scan.__slots__}
    fields |= {"event_type": ScanType(row["event_type"]), "event_time": from_datetime(row["event_time"])}
    return Scan(**fields)
