"""What the lake offers. See ``atlas.modules.LakeOperations``.

Only for the light profile so far. ``maintain`` just forgets old versions there: rows outlive ``keep_days`` and no file is
deleted. Copies and recovery are missing in both profiles, and say so.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date
from pathlib import Path

import pyarrow as pa
from sqlalchemy import Engine, inspect

from atlas.core.clock import DAY, Clock, midnight
from atlas.core.control import CONTROL
from atlas.core.errors import ConfigurationError
from atlas.core.lineage import table
from atlas.core.ports import Lake, Locks, RefMove
from atlas.core.settings import Paths, Profile
from atlas.core.tables import OTHER_TABLES, STREAM_TABLES, Policy, TableSpec
from atlas.lake.local import LocalLake
from atlas.lake.locks import FileLocks
from atlas.modules import MaintenanceReport
from atlas.runtime import Runtime, step

PUBLISHED = "published"
KEEP_PUBLICATION_DAYS = 7


def open_lake(profile: Profile, paths: Paths, clock: Clock) -> Lake:
    if profile is Profile.FULL:
        raise ConfigurationError("the full profile has no lake yet")
    return LocalLake(paths.lake, clock)


def open_locks(profile: Profile, paths: Paths, control: Engine) -> Locks:
    """The light profile locks files and does not need ``control``, where the full one takes the locks of PostgreSQL."""
    if profile is Profile.FULL:
        raise ConfigurationError("the full profile has no locks yet")
    return FileLocks(paths.state / "locks")


def migrate(runtime: Runtime) -> tuple[str, ...]:
    _migrate_control(runtime.control)
    changed: list[str] = []
    with step(runtime, "lake.migrate") as current:
        for spec in (*STREAM_TABLES, *OTHER_TABLES):
            before = _shape(runtime.lake, spec)
            runtime.lake.ensure(spec)
            if _shape(runtime.lake, spec) != before:
                changed.append(spec.name)
        current.outputs += [table(name) for name in changed]
    return tuple(changed)


def publish(runtime: Runtime, tables: Sequence[str], run_id: str) -> Mapping[str, int]:
    heads: dict[str, int] = {}
    moves: list[RefMove] = []
    with step(runtime, "lake.publish", partition=run_id) as current:
        for name in tables:
            head, old = runtime.lake.head(name), runtime.lake.head(name, PUBLISHED)
            if head is None:
                raise ConfigurationError(f"{name} has no version to publish")
            heads[name] = head
            if head == old:
                continue
            if old is not None:
                runtime.lake.tag(name, f"{PUBLISHED}-{run_id}", old, KEEP_PUBLICATION_DAYS)
            moves.append(RefMove(name, PUBLISHED, "tag", old, head))
        runtime.lake.move_refs(moves)
        current.outputs += [table(name, head) for name, head in heads.items()]
    return heads


def maintain(runtime: Runtime, day: date) -> tuple[MaintenanceReport, ...]:
    if runtime.profile is Profile.FULL:
        raise ConfigurationError("the maintenance of the full profile is not available yet")
    lake = LocalLake(runtime.paths.lake, runtime.clock)
    end = midnight(day) + DAY
    with step(runtime, "lake.maintain", partition=day.isoformat()) as current:
        reports: list[MaintenanceReport] = []
        for name in lake.names():
            policy = lake.policy(name)
            if policy is not None:
                lake.expire(name, end - policy.snapshot_days * DAY, end)
            reports.append(MaintenanceReport(name, *lake.size(name), None if policy else "it is not a table of Atlas"))
        current.rows = len(reports)
    return tuple(reports)


def backup(runtime: Runtime, folder: Path) -> Path:
    raise _missing("a copy of the lake")


def restore(runtime: Runtime, folder: Path) -> tuple[str, ...]:
    raise _missing("restoring a copy of the lake")


def rebuild_catalog(runtime: Runtime) -> tuple[str, ...]:
    raise _missing("rebuilding the catalog from its files")


def _missing(what: str) -> ConfigurationError:
    return ConfigurationError(f"{what} is not available yet")


def _shape(lake: Lake, spec: TableSpec) -> tuple[pa.Schema, Policy | None] | None:
    """Columns and policy of a table, None if it does not exist."""
    return (lake.read(spec.name, where="false").schema, lake.policy(spec.name)) if spec.name in lake.names() else None


def _migrate_control(control: Engine) -> None:
    """Create what is missing. SQLAlchemy would leave an older table as it is, and somebody would find out later."""
    CONTROL.create_all(control)
    with control.connect() as connection:
        inspector = inspect(connection)
        for expected in CONTROL.tables.values():
            missing = set(expected.columns.keys()) - {column["name"] for column in inspector.get_columns(expected.name)}
            if missing:
                raise ConfigurationError(f"control.{expected.name} is from an older version without {', '.join(sorted(missing))}: start with an empty folder")
