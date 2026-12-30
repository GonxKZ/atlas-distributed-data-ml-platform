"""The only component that writes the online store and the log of a view.

It takes the rows added to a table since the last run, decides which ones change the state of each key, writes
them online and appends the same rows, with the same stamp, to the log that training reads. If it dies between
the two writes, the next run finds online what is missing in the log.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any, Protocol, cast

import pyarrow as pa
import pyarrow.compute as pc

from atlas.core.clock import Clock, Micros
from atlas.core.features import FeatureView, PublishedState, Reads, State, supersedes
from atlas.core.ports import Lake, Lease, OnlineStore
from atlas.core.tables import feature_log


class Cursors(Protocol):
    def get(self, view: str, source: str) -> int | None: ...
    def set(self, view: str, source: str, snapshot_id: int) -> None: ...


class Publisher:
    def __init__(self, view: FeatureView, lake: Lake, online: OnlineStore, *, cursors: Cursors, clock: Clock, lease: Lease) -> None:
        self._view, self._lake, self._online = view, lake, online
        self._cursors, self._clock, self._lease = cursors, clock, lease
        self._schema = feature_log(view.name, view.features).schema
        self._last_stamp: Micros | None = None

    def run(self) -> int:
        """Publish what changed and return how many states are new."""
        try:
            return self._run()
        except BaseException:
            # A commit may have entered although its answer was lost: read the last stamp again next time.
            self._last_stamp = None
            raise

    def _run(self) -> int:
        view = self._view
        head = self._lake.head(view.source, "published" if view.reads is Reads.PUBLISHED else "main")
        cursor = self._cursors.get(view.name, view.source)
        if head is None or head == cursor:
            return 0
        rows = self._lake.read(view.source, at=head) if view.reads is Reads.PUBLISHED else self._lake.added(view.source, cursor, head)
        arrived = self._newest_by_key(rows)
        online = self._online.read(view, list(arrived))
        last = self._stamp_of_the_log() if self._last_stamp is None else self._last_stamp

        # An earlier run published these and died before logging them. They go first: a second death must not lose them.
        unlogged = [state for state in online.values() if state is not None and state.available_at > last]
        if unlogged:
            last = self._log(unlogged)
        stamp = max(self._clock.now(), last + 1)
        new = [
            PublishedState(state.key, state.event_at, state.revision, state.values, stamp) for state in arrived.values() if supersedes(state, online[state.key])
        ]
        if new:
            self._lease.check()
            self._online.write(view, new)
            last = self._log(new)
        self._last_stamp = last
        self._cursors.set(view.name, view.source, head)
        return len(new)

    def _newest_by_key(self, rows: pa.Table) -> dict[int, State]:
        view, newest = self._view, dict[int, State]()
        revisions = _integers(rows[view.revision]) if view.revision else [0] * rows.num_rows
        values = zip(*(rows[name].cast(pa.float64()).to_pylist() for name in view.features), strict=True)
        for key, event_at, revision, row in zip(_integers(rows[view.entity.value]), _integers(rows[view.event_at]), revisions, values, strict=True):
            state = State(key, event_at, revision, row)
            if supersedes(state, newest.get(key)):
                newest[key] = state
        return newest

    def _stamp_of_the_log(self) -> Micros:
        stamps = self._lake.read(self._view.log, columns=["available_at"])["available_at"].cast(pa.int64())
        return pc.max(stamps).as_py() or 0

    def _log(self, states: Sequence[PublishedState]) -> Micros:
        rows = [
            {
                "key": s.key,
                "event_at": s.event_at,
                "revision": s.revision,
                "available_at": s.available_at,
                **dict(zip(self._view.features, s.values, strict=True)),
            }
            for s in states
        ]
        self._lease.check()
        self._lake.append(self._view.log, pa.Table.from_pylist(rows, schema=self._schema))
        return max(state.available_at for state in states)


def _integers(column: pa.ChunkedArray[Any]) -> list[int]:
    numbers = column.cast(pa.int64()).to_pylist()
    if any(number is None for number in numbers):
        raise ValueError("a key, an instant or a revision is empty")
    return cast("list[int]", numbers)
