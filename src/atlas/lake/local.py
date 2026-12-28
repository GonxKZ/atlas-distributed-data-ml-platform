"""Iceberg tables of the light profile: Parquet files on disk and a catalog in SQLite."""

from __future__ import annotations

import random
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from pathlib import Path
from typing import Final

import pyarrow as pa
import pyarrow.compute as pc
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import CommitFailedException, NoSuchTableError, ValidationException
from pyiceberg.expressions import AlwaysTrue, And, GreaterThanOrEqual, LessThanOrEqual
from pyiceberg.table import Table
from pyiceberg.table.refs import SnapshotRefType
from pyiceberg.table.snapshots import Snapshot as StoredSnapshot
from pyiceberg.transforms import DayTransform, IdentityTransform

from atlas.core.addresses import sqlite
from atlas.core.clock import DAY, MILLISECOND, Clock, Micros
from atlas.core.errors import ConfigurationError, ConflictError
from atlas.core.ports import ByContent, Numbered, RefMove, Snapshot
from atlas.core.tables import Policy, TableSpec, policy_of

COMMITTED_AT: Final = "atlas.at"
"""Instant of the platform clock in the summary of a snapshot. Iceberg stamps the clock of the machine, and a replay has its own."""
ATTEMPTS: Final = 20
_LARGE: Final[Mapping[pa.DataType, pa.DataType]] = {
    pa.large_string(): pa.string(),
    pa.large_binary(): pa.binary(),
    pa.int8(): pa.int32(),
    pa.int16(): pa.int32(),
}


def plain(kind: pa.DataType) -> pa.DataType:
    """The type that Iceberg keeps, with short offsets. PyIceberg answers with long ones when a table has no files."""
    if pa.types.is_map(kind):
        return pa.map_(plain(kind.key_type), plain(kind.item_type))
    if pa.types.is_list(kind) or pa.types.is_large_list(kind):
        return pa.list_(plain(kind.value_type))
    return _LARGE.get(kind, kind)


def _plain_schema(schema: pa.Schema) -> pa.Schema:
    return pa.schema([pa.field(field.name, plain(field.type), field.nullable) for field in schema])


class LocalLake:
    """The port ``Lake`` over PyIceberg. ``where`` is written in the expression language of its scans."""

    def __init__(self, folder: Path, clock: Clock) -> None:
        folder = folder.resolve()
        folder.mkdir(parents=True, exist_ok=True)
        self._clock = clock
        self._catalog = SqlCatalog("atlas", uri=sqlite(folder / "catalog.db"), warehouse=str(folder))

    def ensure(self, spec: TableSpec) -> None:
        """Create the table or add its new columns. Any other difference is refused, also the ones Iceberg would accept."""
        self._catalog.create_namespace_if_not_exists(spec.name.split(".")[0])
        if not self._catalog.table_exists(spec.name):
            self._create(spec)
            return
        table = self._table(spec.name)
        stored = {field.name: field for field in _plain_schema(table.schema().as_arrow())}
        wanted = _plain_schema(spec.schema)
        new = [field for field in wanted if field.name not in stored]
        changed = [field.name for field in wanted if field.name in stored and field != stored[field.name]]
        if changed or stored.keys() - set(wanted.names) or not all(field.nullable for field in new):
            raise ConfigurationError(f"{spec.name} can only get new optional columns: the stored ones are {', '.join(stored)}")
        if new or not spec.properties.items() <= table.properties.items():
            with table.transaction() as change:
                change.set_properties(spec.properties)
                with change.update_schema() as schema:
                    schema.union_by_name(spec.schema)

    def names(self) -> tuple[str, ...]:
        return tuple(sorted(".".join(name) for namespace in self._catalog.list_namespaces() for name in self._catalog.list_tables(namespace)))

    def policy(self, name: str) -> Policy | None:
        return policy_of(self._table(name).properties)

    def head(self, name: str, ref: str = "main") -> int | None:
        snapshot = self._table(name).snapshot_by_name(ref)
        return None if snapshot is None else snapshot.snapshot_id

    def history(self, name: str) -> tuple[Snapshot, ...]:
        return tuple(_described(snapshot) for snapshot in ancestors(self._table(name)))

    def read(self, name: str, *, at: int | str | None = None, columns: Sequence[str] | None = None, where: str | None = None) -> pa.Table:
        table = self._table(name)
        if isinstance(at, str):
            named = table.snapshot_by_name(at)
            if named is None:
                raise ConfigurationError(f"{name} has no version called {at}")
            at = named.snapshot_id
        return _short(table.scan(where or AlwaysTrue(), ("*",) if columns is None else tuple(columns), snapshot_id=at).to_arrow())

    def added(self, name: str, since: int | None, until: int) -> pa.Table:
        table = self._table(name)
        if since == until:
            return self.read(name, at=until).slice(0, 0)
        if since not in {snapshot.snapshot_id for snapshot in ancestors(table, until)}:
            return self.read(name, at=until)
        return _short(table.incremental_append_scan(from_snapshot_id_exclusive=since, to_snapshot_id_inclusive=until).to_arrow())

    def append(self, name: str, rows: pa.Table, *, note: Mapping[str, str] | None = None) -> int:
        table = self._table(name)
        table.append(_fitted(table, rows), self._summary(note))
        return _head(table)

    def append_once(self, name: str, rows: pa.Table, batch: Numbered | ByContent) -> bool:
        if isinstance(batch, Numbered):
            mark = f"atlas.last_batch.{batch.source}"
            properties = {mark: str(batch.number)}

            def seen(table: Table) -> bool:
                return int(table.properties.get(mark, "-1")) >= batch.number
        else:
            properties = {}

            def seen(table: Table) -> bool:
                return table.scan(f"_batch_id = '{batch.digest}'", ("_batch_id",), limit=1).to_arrow().num_rows > 0

        def write(table: Table) -> bool:
            if seen(table):
                return False
            with table.transaction() as change:
                change.append(_fitted(table, rows), self._summary())
                change.set_properties(properties)
            return True

        return self._retried(name, write)

    def append_new(self, name: str, rows: pa.Table, key: Sequence[str]) -> int:
        """The last column of ``key`` is the one that changes with every correction: its range says which files to look at."""
        if not rows.num_rows:
            return 0
        version = key[-1]
        first, last = pc.min(rows[version]).as_py(), pc.max(rows[version]).as_py()
        since, until = GreaterThanOrEqual(version, first), LessThanOrEqual(version, last)  # pyright: ignore[reportCallIssue] - the constructors have no types

        def write(table: Table) -> int:
            stored = table.scan(And(since, until), tuple(key)).to_arrow()
            known = stored.select(list(key)).cast(pa.schema([rows.schema.field(column) for column in key]))
            new = rows.join(known, list(key), join_type="left anti")
            if new.num_rows:
                table.append(_fitted(table, new), self._summary())
            return new.num_rows

        return self._retried(name, write)

    def replace(self, name: str, rows: pa.Table, *, where: str | None = None) -> int:
        table = self._table(name)
        if where is None and self.size(name)[0] == 0:
            table.append(_fitted(table, rows), self._summary())
        else:
            table.overwrite(_fitted(table, rows), where or AlwaysTrue(), self._summary())
        return _head(table)

    def tag(self, name: str, tag: str, snapshot_id: int, keep_days: int | None = None) -> None:
        age = None if keep_days is None else keep_days * DAY // MILLISECOND
        self._table(name).manage_snapshots().create_tag(snapshot_id, tag, max_ref_age_ms=age).commit()

    def drop_ref(self, name: str, ref: str) -> None:
        table = self._table(name)
        if ref in table.refs():
            change = table.manage_snapshots()
            tagged = table.refs()[ref].snapshot_ref_type is SnapshotRefType.TAG
            (change.remove_tag(ref) if tagged else change.remove_branch(ref)).commit()

    def move_refs(self, moves: Sequence[RefMove]) -> None:
        """SQLite cannot commit several tables at once: all are checked first and then moved one by one."""
        for move in moves:
            current = self.head(move.table, move.ref)
            if current != move.expected:
                raise ConflictError(f"{move.ref} of {move.table} is at {current} and not at {move.expected}")
        for move in moves:
            change = self._table(move.table).manage_snapshots()
            if move.ref == "main":
                change.set_current_snapshot(move.target).commit()
            elif move.kind == "tag":
                change.create_tag(move.target, move.ref).commit()
            else:
                change.create_branch(move.target, move.ref).commit()

    def expire(self, name: str, before: Micros, now: Micros) -> None:
        """Forget the versions committed before an instant, and the tags whose time is over at ``now``.

        The way back from the current version to the last commit of each stream job stays whole. A job looks for that
        commit from version to version, and if one is missing it believes that it never wrote.
        """
        table = self._table(name)
        when = {snapshot.snapshot_id: _described(snapshot).committed_at for snapshot in table.snapshots()}
        for tag, ref in table.refs().items():
            if ref.max_ref_age_ms is not None and when[ref.snapshot_id] + ref.max_ref_age_ms * MILLISECOND < now:
                self.drop_ref(name, tag)
        line, jobs, kept = list(ancestors(table)), set[str](), 1
        for number, snapshot in enumerate(line, start=1):
            job = _described(snapshot).summary.get("flink.job-id")
            if when[snapshot.snapshot_id] >= before or (job is not None and job not in jobs):
                kept = number
            jobs.update([job] if job else [])
        table = self._table(name)
        needed = {snapshot.snapshot_id for snapshot in line[:kept]} | {ref.snapshot_id for ref in table.refs().values()}
        old = [snapshot for snapshot in when if snapshot not in needed]
        if old:
            table.maintenance.expire_snapshots().by_ids(old).commit()

    def size(self, name: str) -> tuple[int, int, int, int]:
        """Rows, files and bytes of the current version, and how many versions there are."""
        table = self._table(name)
        totals = next((_described(snapshot).summary for snapshot in ancestors(table)), dict[str, str]())
        rows, files, size = (int(totals.get(key, "0")) for key in ("total-records", "total-data-files", "total-files-size"))
        return rows, files, size, len(table.snapshots())

    def _create(self, spec: TableSpec) -> None:
        with self._catalog.create_table_transaction(spec.name, spec.schema, properties=spec.properties) as change:
            if spec.day is not None:
                with change.update_spec() as partition:
                    partition.add_field(spec.day, DayTransform(), f"{spec.day}_day")
            with change.update_sort_order() as order:
                for column in spec.order:
                    order.asc(column, IdentityTransform())
            change.append(spec.schema.empty_table(), self._summary())

    def _table(self, name: str) -> Table:
        try:
            return self._catalog.load_table(name)
        except NoSuchTableError:
            raise ConfigurationError(f"{name} does not exist: whoever writes it has not run, or `atlas migrate` is missing") from None

    def _summary(self, note: Mapping[str, str] | None = None) -> dict[str, str]:
        return {**(note or {}), COMMITTED_AT: str(self._clock.now())}

    def _retried[T](self, name: str, write: Callable[[Table], T]) -> T:
        """Look again before every attempt: another copy may have written, or a commit may have entered without an answer."""
        lost: Exception | None = None
        for attempt in range(ATTEMPTS):
            table = self._table(name)
            # In this process only. PyIceberg would repeat a rejected commit without looking again.
            table.metadata.properties["commit.retry.num-retries"] = "0"
            try:
                return write(table)
            except (CommitFailedException, ValidationException, OSError) as error:
                lost = error
                time.sleep(min(10, 0.1 * 2**attempt) * random.uniform(0.5, 1))  # nosec B311
        raise ConflictError(f"{name} was not written after {ATTEMPTS} attempts") from lost


def ancestors(table: Table, until: int | None = None) -> Iterator[StoredSnapshot]:
    """From a version, or from the current one, back to the oldest that has not expired."""
    snapshot = table.current_snapshot() if until is None else table.snapshot_by_id(until)
    while snapshot is not None:
        yield snapshot
        parent = snapshot.parent_snapshot_id
        snapshot = None if parent is None else table.snapshot_by_id(parent)


def _described(snapshot: StoredSnapshot) -> Snapshot:
    summary = dict(snapshot.summary.additional_properties) if snapshot.summary else {}
    operation = snapshot.summary.operation.value if snapshot.summary else ""
    return Snapshot(snapshot.snapshot_id, int(summary.get(COMMITTED_AT, snapshot.timestamp_ms * MILLISECOND)), operation, summary)


def _head(table: Table) -> int:
    snapshot = table.current_snapshot()
    if snapshot is None:
        raise ConflictError("the table has no version right after a write: somebody has created it again")
    return snapshot.snapshot_id


def _short(rows: pa.Table) -> pa.Table:
    return rows.cast(_plain_schema(rows.schema))


def _fitted(table: Table, rows: pa.Table) -> pa.Table:
    """The rows with the columns of the table, in its order. A missing column or an empty value where none fits is an error."""
    schema = _plain_schema(table.schema().as_arrow())
    missing = set(schema.names) - set(rows.column_names)
    if missing or len(rows.column_names) != len(schema):
        raise ValueError(f"{'.'.join(table.name())} has the columns {', '.join(schema.names)} and not {', '.join(rows.column_names)}")
    return rows.select(schema.names).cast(schema)
