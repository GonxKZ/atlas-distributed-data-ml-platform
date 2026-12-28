"""The ports of one installation, and the wrapper that every step of the platform goes through.

Every port is built by one function of the module that owns it, and not before somebody uses it: opening an installation
loads no library, and in the full profile the ports that do not exist yet only fail for whoever needs them.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Generator, Sequence
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from threading import Lock
from typing import Any, cast

from pydantic_settings import SettingsConfigDict
from sqlalchemy import Engine, create_engine, insert

from atlas.core.addresses import sqlite
from atlas.core.clock import Clock, Micros, SystemClock, to_datetime
from atlas.core.control import task_runs
from atlas.core.errors import ConfigurationError
from atlas.core.lineage import DatasetRef, LineageEmitter, lineage_run
from atlas.core.ports import EventLog, Lake, Locks, OnlineStore
from atlas.core.settings import ROOT, ModuleSettings, Paths, Profile


class RuntimeSettings(ModuleSettings):
    """Which installation to open."""

    model_config = SettingsConfigDict(env_prefix="ATLAS_RUNTIME_")

    profile: Profile = Profile.LIGHT
    home: Path = ROOT / "data"
    """Folder of the light profile, and where the full one leaves what it can throw away."""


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


@contextmanager
def open_runtime(*, profile: Profile | None = None, paths: Paths | None = None, clock: Clock | None = None) -> Generator[Runtime]:
    """The installation that the environment describes, except for what the caller decides."""
    settings = RuntimeSettings()
    profile, paths, clock = profile or settings.profile, paths or Paths(settings.home), clock or SystemClock()
    if profile is Profile.LIGHT and "?" in str(paths.home.resolve()):
        raise ConfigurationError(f"DuckDB cannot write in {paths.home}, because of its question mark: choose another folder with ATLAS_RUNTIME_HOME")

    def lake() -> Lake:
        from atlas.lake.api import open_lake

        return open_lake(profile, paths, clock)

    def locks() -> Locks:
        from atlas.lake.api import open_locks

        return open_locks(profile, paths, control)

    def online() -> OnlineStore:
        from atlas.features.api import open_online_store

        return open_online_store(profile, paths, clock)

    def events() -> EventLog:
        from atlas.events.api import open_event_log

        return open_event_log(profile, paths, clock)

    def lineage() -> LineageEmitter:
        from atlas.lineage.api import open_emitter

        return open_emitter(control)

    with ExitStack() as stack:
        control = _on_first_use(stack, lambda: _open_control(profile, paths), close="dispose")
        yield Runtime(
            profile,
            paths,
            clock,
            _on_first_use(stack, lake),
            control,
            _on_first_use(stack, online, close="close"),
            _on_first_use(stack, events, close="close"),
            _on_first_use(stack, locks),
            _on_first_use(stack, lineage),
        )


class _FirstUse:
    """Takes the place of a port, and builds it when it is asked for the first thing."""

    def __init__(self, build: Callable[[], object]) -> None:
        self._build, self._port, self._building = build, None, Lock()

    def __getattr__(self, name: str) -> Any:
        with self._building:
            if self._port is None:
                self._port = self._build()
        return getattr(self._port, name)

    def _finish(self, close: str) -> None:
        if self._port is not None:
            getattr(self._port, close)()


def _on_first_use[T](stack: ExitStack, build: Callable[[], T], *, close: str | None = None) -> T:
    port = _FirstUse(build)
    if close is not None:
        stack.callback(port._finish, close)  # pyright: ignore[reportPrivateUsage]
    return cast("T", port)


def _open_control(profile: Profile, paths: Paths) -> Engine:
    if profile is Profile.FULL:
        raise ConfigurationError("the full profile has no control database yet")
    paths.state.mkdir(parents=True, exist_ok=True)
    # SQLite has no schemas, and two writers wait for each other instead of failing at once.
    engine = create_engine(sqlite(paths.state / "control.db"), connect_args={"timeout": 60})
    return engine.execution_options(schema_translate_map={"control": None})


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
