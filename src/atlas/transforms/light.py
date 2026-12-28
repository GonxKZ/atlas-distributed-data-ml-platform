"""The light profile: dbt works in a DuckDB file, with a copy of the lake tables that it reads.

The file is in ``paths.work`` and can be deleted at any moment between two nights. What the rest of the platform reads is
the lake, where ``publish_gold`` takes the tables that the last run left here.
"""

from __future__ import annotations

from collections.abc import Generator, Iterable, Mapping, Sequence
from contextlib import contextmanager
from datetime import date
from pathlib import Path

import duckdb
import pyarrow as pa

from atlas.core.errors import RefusedError
from atlas.core.ports import Lake
from atlas.core.settings import Paths
from atlas.modules import Stage

DATABASE = "atlas.duckdb"


def folder(paths: Paths) -> Path:
    path = paths.work / "dbt"
    path.mkdir(parents=True, exist_ok=True)
    return path


@contextmanager
def _open(paths: Paths) -> Generator[duckdb.DuckDBPyConnection]:
    with duckdb.connect(folder(paths) / DATABASE) as connection:
        connection.execute("set TimeZone = 'UTC'")
        yield connection


def load(paths: Paths, lake: Lake, tables: Iterable[str]) -> Mapping[str, int]:
    """Copy the lake tables that dbt is going to read, and return the version of each one."""
    versions: dict[str, int] = {}
    with _open(paths) as connection:
        connection.execute("create table if not exists runs (stage varchar primary key, day date not null)")
        for name in tables:
            head = lake.head(name)
            if head is None:
                raise RefusedError(f"{name} does not exist yet, and dbt reads it")
            versions[name] = head
            connection.execute(f"create schema if not exists {name.split('.', maxsplit=1)[0]}")
            connection.register("incoming", lake.read(name, at=head))
            connection.execute(f"create or replace table {name} as select * from incoming")
            connection.unregister("incoming")
    return versions


def finished(paths: Paths, stage: Stage, day: date) -> None:
    with _open(paths) as connection:
        connection.execute("insert or replace into runs values (?, ?)", [stage.value, day])


def collect(paths: Paths, stage: Stage, day: date, tables: Sequence[str]) -> Mapping[str, pa.Table]:
    """What the last run of a stage left, if it was the one of that day."""
    with _open(paths) as connection:
        known = connection.execute("select count(*) from information_schema.tables where table_name = 'runs'").fetchone()
        row = connection.execute("select day from runs where stage = ?", [stage.value]).fetchone() if known and known[0] else None
        if row is None or row[0] != day:
            raise RefusedError(f"the last transformation of {stage} is not the one of {day}: transform that day first")
        return {name: connection.execute(f"select * from {name}").to_arrow_table() for name in tables}
