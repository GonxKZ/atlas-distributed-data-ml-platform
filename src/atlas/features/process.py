"""The publisher of the platform: one process for every view and for the answers of the service."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any

from sqlalchemy import insert, select, update

from atlas.core.clock import to_datetime
from atlas.core.control import publisher_cursors
from atlas.core.features import FeatureService, FeatureView, Reads
from atlas.core.lineage import feature, table
from atlas.core.ports import Lease
from atlas.core.tables import feature_log
from atlas.features.outbox import Outbox
from atlas.features.publisher import Publisher
from atlas.modules import PublishReport
from atlas.runtime import Runtime, step


class ControlCursors:
    def __init__(self, runtime: Runtime) -> None:
        self._runtime = runtime

    def get(self, view: str, source: str) -> int | None:
        with self._runtime.control.connect() as connection:
            return connection.scalar(select(publisher_cursors.c.snapshot_id).where(*self._row(view, source)))

    def set(self, view: str, source: str, snapshot_id: int) -> None:
        values = {"snapshot_id": snapshot_id, "updated_at": to_datetime(self._runtime.clock.now())}
        with self._runtime.control.begin() as connection:
            if not connection.execute(update(publisher_cursors).where(*self._row(view, source)).values(values)).rowcount:
                connection.execute(insert(publisher_cursors).values(feature_view=view, source_table=source, **values))

    def _row(self, view: str, source: str) -> tuple[Any, Any]:
        return publisher_cursors.c.feature_view == view, publisher_cursors.c.source_table == source


class PublisherProcess:
    def __init__(self, runtime: Runtime, views: Mapping[str, FeatureView], services: Callable[[], Mapping[str, FeatureService]], lease: Lease) -> None:
        self._runtime, self._cursors = runtime, ControlCursors(runtime)
        for view in views.values():
            runtime.lake.ensure(feature_log(view.name, view.features))
        self._publishers = [
            (view, Publisher(view, runtime.lake, runtime.online, cursors=self._cursors, clock=runtime.clock, lease=lease)) for view in views.values()
        ]
        self._outbox = Outbox(runtime, lease, services)

    def run_once(self) -> PublishReport:
        states = {view.name: self._publish(view, publisher) for view, publisher in self._publishers}
        return PublishReport(states, self._outbox.deliver())

    def _publish(self, view: FeatureView, publisher: Publisher) -> int:
        lake = self._runtime.lake
        if view.source not in lake.names():
            return 0  # nobody has built it yet, as in the first day of an installation
        head = lake.head(view.source, "published" if view.reads is Reads.PUBLISHED else "main")
        if head is None or head == self._cursors.get(view.name, view.source):
            return 0
        with step(self._runtime, f"features.publish.{view.name}", inputs=[table(view.source, head)]) as current:
            current.rows = publisher.run()
            if current.rows:
                current.outputs += [table(view.log, lake.head(view.log)), feature(view.name)]
            return current.rows
