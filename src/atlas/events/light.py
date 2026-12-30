"""The stream of the light profile: the rules of the Flink job in one Python process.

A checkpoint is prepared whole on disk before the first table changes: its rows, the positions that it read and the state
of the windows. Every commit carries its number, with the keys that Flink uses, so a run that died between two tables is
finished by the next one, which writes only what is missing. It has one source topic, reads everything that is waiting at
once and does not go back to older checkpoints.
"""

from __future__ import annotations

import json
import shutil
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Final

import pyarrow as pa

from atlas.core.clock import Micros
from atlas.core.events import PARTITIONS, SCANS, Accepted, Message, Position, Rejected, Scan, ScanType
from atlas.core.lineage import table, topic
from atlas.core.tables import STREAM_TABLES
from atlas.core.windows import Verdict, WindowPolicy, WindowRow
from atlas.events.avro import ScanDecoder
from atlas.events.operator import PartitionClock, WindowOperator
from atlas.modules import StreamReport
from atlas.runtime import Runtime, Step, step

JOB: Final = "light-stream"
JOB_KEY: Final = "flink.job-id"
CHECKPOINT_KEY: Final = "flink.max-committed-checkpoint-id"
READ_AT_ONCE: Final = 60_000


@dataclass(slots=True)
class _State:
    checkpoint: int
    offsets: dict[int, int]
    clock: PartitionClock
    operator: WindowOperator


class LightStream:
    def __init__(self, runtime: Runtime) -> None:
        self._runtime = runtime
        self._policy = WindowPolicy()
        self._decoder = ScanDecoder(SCANS)
        folder = runtime.paths.state / "stream"
        self._saved, self._draft, self._pending = folder / "checkpoint.json", folder / "draft", folder / "pending"
        self._state: _State | None = None
        self._since = runtime.clock.now()
        """Silence is counted from here, for the partitions that never sent anything."""

    def run_once(self) -> StreamReport:
        with step(self._runtime, "events.stream", inputs=[topic(SCANS)]) as current:
            try:
                return self._run(current)
            except BaseException:
                self._state, self._since = None, self._runtime.clock.now()  # what is in memory may be ahead of what is on disk
                raise

    def _run(self, current: Step) -> StreamReport:
        self._commit(current, again=True)
        state = self._state = self._state or self._restored()
        messages = self._waiting(state)
        rows, report = self._processed(state, messages)
        if messages:
            state.checkpoint += 1
            for message in messages:
                state.offsets[message.position.partition] = message.position.offset + 1
            self._prepare(state, rows)
            self._commit(current, again=False)
        current.rows = report.read
        current.detail = {"rejected": report.rejected, "duplicates": report.duplicates, "late": report.late, "windows": report.windows}
        return report

    def _waiting(self, state: _State) -> Sequence[Message]:
        found: list[Message] = []
        offsets = dict(state.offsets)
        while messages := self._runtime.events.read(SCANS, offsets, READ_AT_ONCE):
            found += messages
            offsets.update({message.position.partition: message.position.offset + 1 for message in messages})
        return found

    def _processed(self, state: _State, messages: Sequence[Message]) -> tuple[dict[str, list[dict[str, object]]], StreamReport]:
        """Rows by table. The watermark moves once, after the whole batch: moving it with every message gives the same windows and costs far more."""
        now, duplicates = self._runtime.clock.now(), 0
        rows: dict[str, list[dict[str, object]]] = {spec.name: [] for spec in STREAM_TABLES}
        windows: list[WindowRow] = []
        for message in messages:
            result = self._decoder.decode(message)
            rows["bronze.events"].append(_event(result))
            if isinstance(result, Rejected):
                rows["bronze.rejected"].append(_rejected(result, self._decoder.version))
                continue
            processed = state.operator.process(result.scan)
            state.clock.observe(message.position.partition, result.scan.event_time, now)
            windows += processed.rows
            if result.scan.event_type is ScanType.HEARTBEAT:
                continue
            if processed.verdict is Verdict.DUPLICATE:
                duplicates += 1
            else:
                rows["silver.late" if processed.verdict is Verdict.LATE else "staging.parcel_scans"].append(_scan(result))
        watermark = state.clock.watermark(now)
        windows += state.operator.advance(watermark)
        rows["gold.windows_live"] = [_window(row, self._policy.size) for row in windows]
        return rows, StreamReport(len(messages), len(rows["bronze.rejected"]), duplicates, len(rows["silver.late"]), len(windows), watermark)

    def _prepare(self, state: _State, rows: dict[str, list[dict[str, object]]]) -> None:
        """Everything of the checkpoint goes to a folder that only takes its final name once it is complete."""
        shutil.rmtree(self._draft, ignore_errors=True)
        self._draft.mkdir(parents=True)
        for spec in STREAM_TABLES:
            if rows[spec.name]:
                with pa.OSFile(str(self._draft / f"{spec.name}.arrow"), "wb") as file, pa.ipc.new_file(file, spec.schema) as writer:
                    writer.write_table(pa.Table.from_pylist(rows[spec.name], schema=spec.schema))
        saved = {"checkpoint": state.checkpoint, "offsets": state.offsets, "operator": state.operator.snapshot()}
        (self._draft / self._saved.name).write_text(json.dumps(saved), encoding="utf-8")
        self._draft.rename(self._pending)

    def _commit(self, current: Step, *, again: bool) -> None:
        """Take the prepared checkpoint to the tables. ``again`` is for one that somebody left halfway."""
        checkpoint = self._pending / self._saved.name
        if checkpoint.is_file():
            number = int(json.loads(checkpoint.read_text(encoding="utf-8"))["checkpoint"])
            for spec in STREAM_TABLES:
                rows = self._pending / f"{spec.name}.arrow"
                if rows.is_file() and not (again and self._committed(spec.name) >= number):
                    with pa.OSFile(str(rows)) as file:
                        batch = pa.ipc.open_file(file).read_all()
                    note = {JOB_KEY: JOB, CHECKPOINT_KEY: str(number)}
                    current.outputs.append(table(spec.name, self._runtime.lake.append(spec.name, batch, note=note)))
            checkpoint.replace(self._saved)
        shutil.rmtree(self._pending, ignore_errors=True)

    def _committed(self, name: str) -> int:
        ours = (entry.summary for entry in self._runtime.lake.history(name) if entry.summary.get(JOB_KEY) == JOB)
        return next((int(summary[CHECKPOINT_KEY]) for summary in ours), 0)

    def _restored(self) -> _State:
        clock = PartitionClock(self._policy, range(PARTITIONS), self._since)
        if not self._saved.is_file():
            return _State(0, dict.fromkeys(range(PARTITIONS), 0), clock, WindowOperator(self._policy))
        saved = json.loads(self._saved.read_text(encoding="utf-8"))
        operator = WindowOperator.restore(self._policy, saved["operator"]["ids"], [tuple(window) for window in saved["operator"]["windows"]])
        return _State(saved["checkpoint"], {int(partition): offset for partition, offset in saved["offsets"].items()}, clock, operator)


def _position(position: Position, kafka_time: Micros) -> dict[str, object]:
    return {"topic": position.topic, "partition": position.partition, "offset": position.offset, "kafka_time": kafka_time}


def _event(result: Accepted | Rejected) -> dict[str, object]:
    message, scan = result.message, result.scan if isinstance(result, Accepted) else None
    return {
        **_position(message.position, message.kafka_time),
        "key": message.key,
        "headers": list(message.headers.items()),
        "schema_fingerprint": result.schema_fingerprint,
        "event_id": scan and scan.event_id,
        "event_type": scan and scan.event_type.value,
        "event_time": scan and scan.event_time,
        "payload": message.payload,
    }


def _rejected(result: Rejected, decoder: str) -> dict[str, object]:
    reason = {"error_code": result.code.value, "error_detail": result.detail, "schema_fingerprint": result.schema_fingerprint, "decoder_version": decoder}
    return {**_position(result.message.position, result.message.kafka_time), **reason}


def _scan(result: Accepted) -> dict[str, object]:
    fields = {name: getattr(result.scan, name) for name in Scan.__slots__}
    return {**fields, **_position(result.message.position, result.message.kafka_time)}


def _window(row: WindowRow, size: Micros) -> dict[str, object]:
    counts = {"events": row.events, "incidents": row.incidents, "loaded": row.loaded}
    return {"hub_id": row.hub_id, "window_start": row.window_end - size, "window_end": row.window_end, **counts}
