"""The ports of one installation, and the wrapper that every step of the platform goes through.

``open_runtime`` is missing here: the first package writes it, with the five functions that build the ports.
"""

from __future__ import annotations

import time
from collections.abc import Generator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field

from sqlalchemy import Engine, insert

from atlas.core.clock import Clock, Micros, to_datetime
from atlas.core.control import task_runs
from atlas.core.lineage import DatasetRef, LineageEmitter, lineage_run
from atlas.core.ports import EventLog, Lake, Locks, OnlineStore
from atlas.core.settings import Paths, Profile


@dataclass(frozen=True, slots=True)
class Runtime:
    """What a module needs from the outside. The functions of every module take it as their first argument."""

    profile: Profile
    paths: Paths
    clock: Clock
    lake: Lake
    control: Engine
    online: OnlineStore
    events: EventLog
    locks: Locks
    lineage: LineageEmitter


@dataclass(slots=True)
class Step:
    """What a step has done so far. It fills this in as it learns it."""

    inputs: list[DatasetRef]
    outputs: list[DatasetRef]
    rows: int | None = None
    detail: dict[str, object] = field(default_factory=dict[str, object])


@contextmanager
def step(
    runtime: Runtime, task: str, *, partition: str | None = None, inputs: Sequence[DatasetRef] = (), outputs: Sequence[DatasetRef] = ()
) -> Generator[Step]:
    """Report the lineage of a step and leave one line in ``control.task_runs``, also when it fails."""
    started, begun = runtime.clock.now(), time.monotonic()
    with lineage_run(runtime.lineage, runtime.clock, task, inputs=inputs, outputs=outputs) as run:
        current = Step(run.inputs, run.outputs)
        try:
            yield current
        except BaseException as error:
            try:
                _record(runtime, task, partition, "failed", current, started, begun)
            except Exception as lost:  # the reason of the failure matters more than its record
                error.add_note(f"the failure of {task} could not be recorded: {lost}")
            raise
        _record(runtime, task, partition, "done", current, started, begun)


def _record(runtime: Runtime, task: str, partition: str | None, outcome: str, current: Step, started: Micros, begun: float) -> None:
    line = {"task": task, "partition": partition, "outcome": outcome, "rows": current.rows, "detail": current.detail or None}
    times = {"started_at": to_datetime(started), "finished_at": to_datetime(runtime.clock.now()), "seconds": time.monotonic() - begun}
    with runtime.control.begin() as connection:
        connection.execute(insert(task_runs), [{**line, **times}])
