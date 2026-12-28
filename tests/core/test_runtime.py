"""The wrapper of every step: one line per run, its lineage, and the reason of a failure untouched."""

from __future__ import annotations

from pathlib import Path
from typing import Any, cast

import pytest
from sqlalchemy import create_engine, select

from atlas.core import control
from atlas.core.clock import ManualClock, to_datetime
from atlas.core.lineage import LineageEvent, RunState, source, table
from atlas.core.settings import Paths, Profile
from atlas.runtime import Runtime, step

T0 = 1_780_000_000_000_000


class Notebook:
    def __init__(self) -> None:
        self.events: list[LineageEvent] = []

    def emit(self, event: LineageEvent) -> None:
        self.events.append(event)


def _runtime(tmp_path: Path, notebook: Notebook, *, tables: bool = True) -> Runtime:
    engine = create_engine("sqlite://").execution_options(schema_translate_map={"control": None})
    if tables:
        control.CONTROL.create_all(engine)
    missing = cast("Any", None)
    return Runtime(Profile.LIGHT, Paths(tmp_path), ManualClock(T0), missing, engine, missing, missing, missing, notebook)


def test_a_step_leaves_its_rows_and_the_versions_it_learned(tmp_path: Path) -> None:
    notebook = Notebook()
    runtime = _runtime(tmp_path, notebook)
    with step(runtime, "ingest", partition="2026-12-28", inputs=[source("orders")]) as current:
        current.rows = 7
        current.outputs.append(table("bronze.orders", 42))
    with runtime.control.connect() as connection:
        line = connection.execute(select(control.task_runs)).one()
    assert (line.task, line.partition, line.outcome, line.rows, line.started_at) == ("ingest", "2026-12-28", "done", 7, to_datetime(T0))
    assert line.seconds >= 0
    assert [event.state for event in notebook.events] == [RunState.START, RunState.COMPLETE]
    assert notebook.events[-1].outputs[0].version == "42"


def test_a_failure_is_recorded_and_comes_out_as_it_was(tmp_path: Path) -> None:
    notebook = Notebook()
    runtime = _runtime(tmp_path, notebook)
    with pytest.raises(KeyError, match="orders"), step(runtime, "ingest"):
        raise KeyError("orders")
    with runtime.control.connect() as connection:
        assert connection.execute(select(control.task_runs.c.outcome)).scalar_one() == "failed"
    assert notebook.events[-1].state is RunState.FAIL


def test_losing_the_database_does_not_hide_the_first_error(tmp_path: Path) -> None:
    runtime = _runtime(tmp_path, Notebook(), tables=False)
    with pytest.raises(KeyError, match="orders") as caught, step(runtime, "ingest"):
        raise KeyError("orders")
    assert "could not be recorded" in caught.value.__notes__[0]
