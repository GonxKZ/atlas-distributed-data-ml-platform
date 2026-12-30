"""The ports of an installation, and the wrapper of every step: one line per run, its lineage, and the reason of a failure untouched."""

from __future__ import annotations

import subprocess
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any, cast

import pytest
from sqlalchemy import create_engine, insert, select

from atlas.core import control
from atlas.core.clock import ManualClock, SystemClock, to_datetime
from atlas.core.errors import ConfigurationError
from atlas.core.lineage import LineageEvent, RunState, source, table
from atlas.core.settings import ROOT, Paths, Profile
from atlas.runtime import Runtime, open_runtime, step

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


def test_the_light_profile_is_a_folder(tmp_path: Path) -> None:
    clock = ManualClock(T0)
    for _ in range(2):  # whatever one process leaves, the next one finds
        with open_runtime(profile=Profile.LIGHT, paths=Paths(tmp_path), clock=clock) as runtime:
            control.CONTROL.create_all(runtime.control)
            with runtime.locks.hold("anything", wait=False), step(runtime, "try"):
                runtime.events.send("topic", 0, b"", b"message", {})
            assert runtime.lake.names() == ()
    with open_runtime(profile=Profile.LIGHT, paths=Paths(tmp_path), clock=clock) as runtime:
        assert len(runtime.events.read("topic", {0: 0}, 10)) == 2, "closing sends what was queued"
        with runtime.control.connect() as connection:
            assert len(connection.execute(select(control.task_runs)).all()) == 2
            assert len(connection.execute(select(control.lineage_events)).all()) == 4


def test_opening_loads_no_library_of_any_port(tmp_path: Path) -> None:
    code = (
        "import sys; from pathlib import Path; from atlas.core.settings import Paths; from atlas.runtime import open_runtime\n"
        f"with open_runtime(paths=Paths(Path({str(tmp_path)!r}))): print(sorted({{'pyiceberg', 'feast', 'fastavro', 'pandas'}} & set(sys.modules)))"
    )
    assert subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True).stdout == "[]\n"


USES: list[Callable[[Runtime], object]] = [
    lambda runtime: runtime.lake.names(),
    lambda runtime: runtime.locks.hold("anything", wait=False),
    lambda runtime: runtime.online.read(cast("Any", None), []),
    lambda runtime: runtime.events.flush(1),
    lambda runtime: runtime.control.connect(),
]


@pytest.mark.parametrize("use", USES)
def test_a_port_that_the_full_profile_does_not_have_yet_fails_when_it_is_used(tmp_path: Path, use: Callable[[Runtime], object]) -> None:
    with open_runtime(profile=Profile.FULL, paths=Paths(tmp_path)) as runtime, pytest.raises(ConfigurationError, match="full profile"):
        use(runtime)


def test_the_environment_says_which_installation_to_open(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ATLAS_RUNTIME_PROFILE", "full")
    monkeypatch.setenv("ATLAS_RUNTIME_HOME", str(tmp_path / "home"))
    with open_runtime() as runtime:
        assert (runtime.profile, runtime.paths.home) == (Profile.FULL, tmp_path / "home")
        assert isinstance(runtime.clock, SystemClock)
    monkeypatch.undo()
    with open_runtime(clock=ManualClock(T0), profile=Profile.FULL) as runtime:
        assert runtime.paths.home == ROOT / "data"


def test_a_line_of_one_installation_is_not_seen_from_another(tmp_path: Path) -> None:
    line = {"source": "orders", "mark": "1", "updated_at": to_datetime(T0)}
    with open_runtime(paths=Paths(tmp_path / "a")) as first, open_runtime(paths=Paths(tmp_path / "b")) as second:
        for runtime in (first, second):
            control.CONTROL.create_all(runtime.control)
        with first.control.begin() as connection:
            connection.execute(insert(control.extraction_marks), [line])
        with second.control.connect() as connection:
            assert connection.execute(select(control.extraction_marks)).all() == []


def test_a_folder_where_duckdb_cannot_write_is_refused_at_once(tmp_path: Path) -> None:
    """It takes what follows a question mark for options, and would leave its files beside the folder."""
    with pytest.raises(ConfigurationError, match=r"where\?.*ATLAS_RUNTIME_HOME"), open_runtime(profile=Profile.LIGHT, paths=Paths(tmp_path / "where?")):
        pass
    assert list(tmp_path.iterdir()) == []
