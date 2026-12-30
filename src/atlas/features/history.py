"""What would have been online before the platform existed.

It is an estimate, and that is why it has a table of its own, ``gold.<view>_history``. The old readings say when each one
was uploaded; what is supposed is how long the platform would have taken since then. From the first stamp of the log on,
the log is what counts.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Final

import pyarrow as pa

from atlas.core.clock import HOUR, MINUTE, Micros
from atlas.core.errors import ConfigurationError
from atlas.core.events import Scan, ScanType
from atlas.core.features import FeatureView, Reads, State, supersedes
from atlas.core.lineage import table
from atlas.core.settings import Profile
from atlas.core.sql import over
from atlas.core.tables import feature_history, feature_log
from atlas.core.windows import WindowPolicy, WindowRow
from atlas.events.operator import WindowOperator
from atlas.runtime import Runtime, Step, step

_SCANS: Final = "bronze.scan_history"
_NIGHTS: Final = """
select *, 0 as revision, event_at + to_microseconds($night) as available_at
from nights
where epoch_us(event_at) + $night <= $now
order by available_at, key
"""


@dataclass(frozen=True, slots=True)
class Cadence:
    """How long each profile takes to make something readable when nothing is broken."""

    publication: Micros
    """Between two runs of the publisher."""
    checkpoint: Micros
    """From what the stream has read until the publisher sees it."""
    night: Micros
    """From midnight until the tables of that night are online."""


CADENCES: Final[Mapping[Profile, Cadence]] = {
    Profile.LIGHT: Cadence(30 * MINUTE, 0, 30 * MINUTE),
    Profile.FULL: Cadence(5 * MINUTE, MINUTE, 3 * HOUR),
}


def rebuild(runtime: Runtime, view: FeatureView) -> int:
    spec = feature_history(view.name, view.features)
    with step(runtime, f"features.history.{view.name}") as current:
        if view.reads is Reads.PUBLISHED:
            rows = _nights(runtime, view, CADENCES[runtime.profile], current)
        elif view.source == "gold.windows_live":
            rows = _windows(runtime, view, CADENCES[runtime.profile], current)
        else:
            raise ConfigurationError(f"nothing says what {view.source} had before the platform")
        for needed in (spec, feature_log(view.name, view.features)):  # whoever joins the two reads both, also before the first publication
            runtime.lake.ensure(needed)
        current.outputs.append(table(spec.name, runtime.lake.replace(spec.name, rows.cast(spec.schema))))
        current.rows = rows.num_rows
        return rows.num_rows


def _nights(runtime: Runtime, view: FeatureView, cadence: Cadence, current: Step) -> pa.Table:
    """A table of dbt has one row for each midnight, so it already says what every night left."""
    head = runtime.lake.head(view.source, "published")
    current.inputs.append(table(view.source, head))
    columns = {view.entity.value: "key", view.event_at: "event_at"} | {name: name for name in view.features}
    nights = runtime.lake.read(view.source, at="published", columns=list(columns)).select(list(columns)).rename_columns(list(columns.values()))
    with over(nights=nights) as sql:
        rows = sql.execute(_NIGHTS, {"night": cadence.night, "now": runtime.clock.now()}).to_arrow_table()
    return rows.select(feature_history(view.name, view.features).schema.names)


def _windows(runtime: Runtime, view: FeatureView, cadence: Cadence, current: Step) -> pa.Table:
    """Every publication until the last upload: what the stream had read by then, and what the publisher made of it."""
    head = runtime.lake.head(_SCANS)
    current.inputs.append(table(_SCANS, head))
    columns = ["scan_id", "scan_type", "scanned_at", "depot_id", "uploaded_at"]
    order = [("uploaded_at", "ascending"), ("scan_id", "ascending")]
    rows = runtime.lake.read(_SCANS, at=head, columns=columns).sort_by(order)  # pyright: ignore[reportUnknownMemberType, reportArgumentType]
    instants = {name: rows[name].cast(pa.int64()).to_pylist() for name in ("scanned_at", "uploaded_at", "depot_id")}
    scans = [
        Scan(str(name), ScanType(str(kind)), int(at or 0), int(hub or 0), "")
        for name, kind, at, hub in zip(rows["scan_id"].to_pylist(), rows["scan_type"].to_pylist(), instants["scanned_at"], instants["depot_id"], strict=True)
    ]
    uploads = [int(at or 0) for at in instants["uploaded_at"]]
    past = _Past(view, WindowPolicy(), tuple(sorted({scan.hub_id for scan in scans})))
    every, done = cadence.publication, 0
    tick = -(-uploads[0] // every) * every if uploads else 0
    past.start(tick - every)
    while done < len(scans) and tick + cadence.checkpoint <= runtime.clock.now():
        ready = done
        while ready < len(scans) and uploads[ready] <= tick:
            ready += 1
        past.publish(scans[done:ready], tick, tick + cadence.checkpoint)
        done, tick = ready, tick + every
    return pa.Table.from_pylist(past.rows, schema=feature_history(view.name, view.features).schema)


class _Past:
    """The stream and the publisher, without any table."""

    def __init__(self, view: FeatureView, policy: WindowPolicy, hubs: tuple[int, ...]) -> None:
        self._view, self._policy, self._hubs = view, policy, hubs
        self._operator, self._online = WindowOperator(policy), dict[int, State]()
        self._next_beat = 0
        self.rows: list[dict[str, object]] = []

    def start(self, instant: Micros) -> None:
        self._next_beat = instant // self._policy.size * self._policy.size

    def publish(self, scans: list[Scan], tick: Micros, stamp: Micros) -> None:
        windows = [row for scan in (*scans, *self._beats(tick)) for row in self._operator.process(scan).rows]
        windows += self._operator.advance(self._policy.watermark(tick))
        before = dict(self._online)
        for state in map(self._state, windows):
            if supersedes(state, self._online.get(state.key)):
                self._online[state.key] = state
        for state in self._online.values():
            if state != before.get(state.key):
                fields: dict[str, object] = {"key": state.key, "event_at": state.event_at, "revision": state.revision, "available_at": stamp}
                self.rows.append(fields | dict(zip(self._view.features, state.values, strict=True)))

    def _beats(self, tick: Micros) -> list[Scan]:
        """The old system sent no heartbeats, and without them a quiet hour would be a gap. One in each length touches every window."""
        beats: list[Scan] = []
        while self._next_beat <= tick:
            beats += [Scan("", ScanType.HEARTBEAT, self._next_beat, hub, "") for hub in self._hubs]
            self._next_beat += self._policy.size
        return beats

    def _state(self, row: WindowRow) -> State:
        return State(row.hub_id, row.window_end, row.events, tuple(float(getattr(row, name)) for name in self._view.features))
