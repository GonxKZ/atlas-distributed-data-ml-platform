"""One name for every dataset, whoever reports it, and the event that ties a run to what it read and wrote."""

from __future__ import annotations

from collections.abc import Generator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Protocol
from uuid import uuid4

from atlas.core.clock import Clock, Micros


@dataclass(frozen=True, slots=True, order=True)
class DatasetRef:
    namespace: str
    name: str
    version: str | None = field(default=None, compare=False)
    """Iceberg snapshot or model version. It travels in the event and does not change the identity of the dataset."""


def table(name: str, snapshot_id: int | None = None) -> DatasetRef:
    return DatasetRef("iceberg://atlas", name, None if snapshot_id is None else str(snapshot_id))


def topic(name: str) -> DatasetRef:
    return DatasetRef("kafka://atlas", name)


def source(name: str) -> DatasetRef:
    return DatasetRef("source://atlas", name)


def feature(name: str) -> DatasetRef:
    return DatasetRef("feast://atlas", name)


def control(name: str) -> DatasetRef:
    """A table of ``core/control.py`` that changes an answer, such as the rates in force."""
    return DatasetRef("control://atlas", name)


def model(name: str, version: int | None = None) -> DatasetRef:
    return DatasetRef("mlflow://atlas", f"models/{name}", None if version is None else str(version))


class RunState(StrEnum):
    START = "START"
    COMPLETE = "COMPLETE"
    FAIL = "FAIL"


@dataclass(frozen=True, slots=True)
class LineageEvent:
    job: str
    run_id: str
    state: RunState
    at: Micros
    inputs: tuple[DatasetRef, ...]
    outputs: tuple[DatasetRef, ...]


class LineageEmitter(Protocol):
    def emit(self, event: LineageEvent) -> None:
        """Never raises: losing an event of lineage must not stop the step that it describes."""
        ...


@dataclass(slots=True)
class LineageRun:
    """Inputs and outputs of a run. Versions are only known halfway, so the step fills them in."""

    inputs: list[DatasetRef]
    outputs: list[DatasetRef]


@contextmanager
def lineage_run(emitter: LineageEmitter, clock: Clock, job: str, *, inputs: Sequence[DatasetRef], outputs: Sequence[DatasetRef]) -> Generator[LineageRun]:
    run_id, run = str(uuid4()), LineageRun(list(inputs), list(outputs))

    def emit(state: RunState) -> None:
        emitter.emit(LineageEvent(job, run_id, state, clock.now(), tuple(run.inputs), tuple(run.outputs)))

    emit(RunState.START)
    try:
        yield run
    except BaseException:
        emit(RunState.FAIL)
        raise
    emit(RunState.COMPLETE)
