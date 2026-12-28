"""What the module of lineage offers. See ``atlas.modules.Lineage``."""

from __future__ import annotations

from collections.abc import Sequence

from sqlalchemy import Engine, select

from atlas.core.control import lineage_events
from atlas.core.lineage import DatasetRef, LineageEmitter, LineageEvent, RunState
from atlas.lineage.emitter import ControlEmitter, from_openlineage
from atlas.modules import Trace
from atlas.runtime import Runtime


def open_emitter(control: Engine) -> LineageEmitter:
    return ControlEmitter(control)


def load_events(runtime: Runtime) -> tuple[LineageEvent, ...]:
    """All of them, oldest first."""
    with runtime.control.connect() as connection:
        rows = connection.scalars(select(lineage_events.c.event).order_by(lineage_events.c.id)).all()
    return tuple(from_openlineage(row) for row in rows)


def reaches(events: Sequence[LineageEvent], origin: DatasetRef, target: DatasetRef) -> bool:
    """One pass in the order of the events, so a run only carries what its inputs had received before.

    It looks at names and not at versions: a run that read an old snapshot of a table counts like one that read the last.
    """
    reached = {origin}
    for event in events:
        if event.state is RunState.COMPLETE and not reached.isdisjoint(event.inputs):
            reached.update(event.outputs)
    return target in reached


def trace(runtime: Runtime, prediction_id: str) -> Trace:
    from atlas.lineage.trace import follow  # it needs the views, and whoever only writes lineage does not

    return follow(runtime, prediction_id)
