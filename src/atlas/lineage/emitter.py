"""Every event of lineage, in the JSON of OpenLineage, one row each in ``control.lineage_events``.

The events are plain dictionaries: importing the library of the standard costs more than most commands. A test compares both.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Mapping
from datetime import datetime
from typing import Any, Final

from sqlalchemy import Engine, insert

from atlas.core.clock import from_datetime, to_datetime
from atlas.core.control import lineage_events
from atlas.core.lineage import DatasetRef, LineageEvent, RunState

PRODUCER: Final = "https://github.com/GonxKZ/atlas-distributed-data-ml-platform"
_RUN_EVENT: Final = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent"
_VERSION: Final = "https://openlineage.io/spec/facets/1-0-1/DatasetVersionDatasetFacet.json#/$defs/DatasetVersionDatasetFacet"

_log = logging.getLogger(__name__)


class ControlEmitter:
    def __init__(self, control: Engine) -> None:
        self._control = control

    def emit(self, event: LineageEvent) -> None:
        line = {"at": to_datetime(event.at), "job": event.job, "run_id": event.run_id, "event": to_openlineage(event)}
        try:
            with self._control.begin() as connection:
                connection.execute(insert(lineage_events), [line])
        except Exception:  # the step that is being described matters more than its description
            _log.warning("an event of lineage of %s was lost", event.job, exc_info=True)


def to_openlineage(event: LineageEvent) -> dict[str, Any]:
    return {
        "eventType": event.state.value,
        "eventTime": to_datetime(event.at).isoformat(),
        "run": {"runId": event.run_id, "facets": {}},
        "job": {"namespace": "atlas", "name": event.job, "facets": {}},
        "inputs": [_dataset(item) for item in event.inputs],
        "outputs": [_dataset(item) for item in event.outputs],
        "producer": PRODUCER,
        "schemaURL": _RUN_EVENT,
    }


def from_openlineage(event: Mapping[str, Any]) -> LineageEvent:
    return LineageEvent(
        event["job"]["name"],
        event["run"]["runId"],
        RunState(event["eventType"]),
        from_datetime(datetime.fromisoformat(event["eventTime"])),
        _references(event["inputs"]),
        _references(event["outputs"]),
    )


def _dataset(item: DatasetRef) -> dict[str, Any]:
    facets = {} if item.version is None else {"version": {"_producer": PRODUCER, "_schemaURL": _VERSION, "datasetVersion": item.version}}
    return {"namespace": item.namespace, "name": item.name, "facets": facets}


def _references(items: Iterable[Mapping[str, Any]]) -> tuple[DatasetRef, ...]:
    return tuple(DatasetRef(item["namespace"], item["name"], item["facets"].get("version", {}).get("datasetVersion")) for item in items)
