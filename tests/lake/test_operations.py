"""Creating the tables, publishing them together and forgetting old versions without breaking anybody."""

from __future__ import annotations

from datetime import timedelta

import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog
from sqlalchemy import select, text

import atlas.lake.api as lake_api
from atlas.core import control
from atlas.core.addresses import sqlite
from atlas.core.clock import DAY, ManualClock, to_datetime, utc_day
from atlas.core.errors import ConfigurationError
from atlas.core.settings import Paths, Profile
from atlas.core.tables import OTHER_TABLES, STREAM_TABLES, TableSpec, columns
from atlas.lake.api import maintain, migrate, publish
from atlas.modules import LakeOperations
from atlas.runtime import Runtime, open_runtime

_: LakeOperations = lake_api

NAMES = ("gold.labels", "gold.windows")
SPECS = [TableSpec(name, columns(("n", pa.int64())), ("n",), "test", snapshot_days=1) for name in NAMES]


def _write(runtime: Runtime, name: str, number: int, *, note: dict[str, str] | None = None) -> int:
    return runtime.lake.append(name, pa.table({"n": [number]}), note=note)


@pytest.fixture
def tables(runtime: Runtime) -> Runtime:
    migrate(runtime)
    for spec in SPECS:
        runtime.lake.ensure(spec)
    return runtime


def test_migrating_twice_changes_nothing(runtime: Runtime) -> None:
    expected = {spec.name for spec in (*STREAM_TABLES, *OTHER_TABLES)}
    assert set(migrate(runtime)) == expected
    assert set(runtime.lake.names()) == expected
    heads = {name: runtime.lake.head(name) for name in expected}
    assert migrate(runtime) == ()
    assert {name: runtime.lake.head(name) for name in expected} == heads


def test_nothing_is_written_outside_the_folder_whatever_its_name_is(runtime: Runtime) -> None:
    migrate(runtime)
    assert list(runtime.paths.home.parent.iterdir()) == [runtime.paths.home]


def test_an_older_control_table_is_refused_and_not_used_by_half(runtime: Runtime) -> None:
    with runtime.control.begin() as connection:
        connection.execute(text("create table extraction_marks (source text primary key)"))
    with pytest.raises(ConfigurationError, match=r"extraction_marks.*mark"):
        migrate(runtime)


def test_publishing_moves_every_table_and_keeps_the_previous_version(tables: Runtime) -> None:
    lake = tables.lake
    first = {name: _write(tables, name, 1) for name in NAMES}
    assert publish(tables, NAMES, "monday") == first
    second = {name: _write(tables, name, 2) for name in NAMES}
    assert {name: lake.head(name, "published") for name in NAMES} == first, "a write shows nothing by itself"
    for _again in range(2):
        assert publish(tables, NAMES, "tuesday") == second
        assert {name: lake.head(name, "published") for name in NAMES} == second
        assert {name: lake.head(name, "published-tuesday") for name in NAMES} == first


def test_expiry_counts_with_the_clock_of_the_platform_and_respects_references(tables: Runtime, clock: ManualClock) -> None:
    lake, name = tables.lake, "gold.labels"
    start = clock.now()
    tagged = _write(tables, name, 0)
    lake.tag(name, "training-1", tagged)
    lake.tag(name, "published-old", tagged, keep_days=2)
    for number in range(1, 5):
        clock.advance_to(start + number * DAY)
        _write(tables, name, number)
    clock.advance_to(start + 5 * DAY)
    day = utc_day(clock.now()) - timedelta(days=1)
    report = {line.table: line for line in maintain(tables, day)}[name]
    assert [entry.committed_at for entry in lake.history(name)] == [start + 4 * DAY]
    assert (report.rows, report.files, report.snapshots) == (5, 5, 2)
    assert lake.read(name, at="training-1")["n"].to_pylist() == [0]
    assert lake.head(name, "published-old") is None
    assert sorted(str(n) for n in lake.read(name)["n"].to_pylist()) == ["0", "1", "2", "3", "4"]
    again = {line.table: line for line in maintain(tables, day)}[name]
    assert again == report


def test_expiry_never_cuts_the_way_to_the_last_commit_of_the_stream(tables: Runtime, clock: ManualClock) -> None:
    """The writer looks for its last commit from version to version. If one is missing it would write everything again."""
    name, start = "gold.labels", clock.now()
    signed = {"flink.job-id": "light-stream", "flink.max-committed-checkpoint-id": "7"}
    _write(tables, name, 0, note={**signed, "flink.max-committed-checkpoint-id": "6"})
    last = _write(tables, name, 1, note=signed)
    clock.advance_to(start + 9 * DAY)
    between, newest = _write(tables, name, 2), _write(tables, name, 3)
    clock.advance_to(start + 12 * DAY)
    maintain(tables, utc_day(clock.now()) - timedelta(days=1))
    assert [entry.id for entry in tables.lake.history(name)] == [newest, between, last]


def test_a_table_that_is_not_ours_is_left_alone(tables: Runtime) -> None:
    catalog = SqlCatalog("atlas", uri=sqlite(tables.paths.lake / "catalog.db"), warehouse=str(tables.paths.lake))
    catalog.create_table("gold.visitor", columns(("n", pa.int64())))
    line = next(line for line in maintain(tables, utc_day(tables.clock.now())) if line.table == "gold.visitor")
    assert line.skipped is not None


def test_a_step_of_the_lake_leaves_its_line(tables: Runtime) -> None:
    publish(tables, NAMES, "monday")
    with tables.control.connect() as connection:
        lines = connection.execute(select(control.task_runs.c.task, control.task_runs.c.partition, control.task_runs.c.started_at)).all()
    assert ("lake.publish", "monday", to_datetime(tables.clock.now())) in [tuple(line) for line in lines]


def test_what_is_missing_says_so(tables: Runtime) -> None:
    folder = tables.paths.work
    with pytest.raises(ConfigurationError, match="not available yet"):
        lake_api.backup(tables, folder)
    with pytest.raises(ConfigurationError, match="not available yet"):
        lake_api.restore(tables, folder)
    with pytest.raises(ConfigurationError, match="not available yet"):
        lake_api.rebuild_catalog(tables)
    with open_runtime(profile=Profile.FULL, paths=Paths(folder)) as full, pytest.raises(ConfigurationError, match="not available yet"):
        maintain(full, utc_day(tables.clock.now()))
