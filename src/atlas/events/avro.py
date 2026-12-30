"""Parcel scans as Avro single objects: two marker bytes, the fingerprint of the schema and the body.

The numbered schemas and their rules are in ``schemas/parcel.scans``. There is one schema so far, so ``WRONG_TYPE`` never
comes out: a field that changes its type is what a second one would bring.
"""

from __future__ import annotations

import io
import json
from collections.abc import Mapping, Sequence
from functools import cache
from typing import Any, Final, cast

from fastavro import parse_schema, schemaless_reader, schemaless_writer  # pyright: ignore[reportUnknownVariableType] - they take any file
from fastavro.schema import fingerprint, to_parsing_canonical_form

from atlas.core.clock import DAY, MINUTE, from_datetime, to_datetime
from atlas.core.events import SCANS, Accepted, Message, Rejected, RejectionCode, Scan, ScanType
from atlas.core.settings import asset
from atlas.core.windows import WindowPolicy

_MARKER: Final = b"\xc3\x01"
_HEADER: Final = len(_MARKER) + 8


@cache
def _schemas(topic: str) -> Sequence[tuple[bytes, Any]]:
    """Header and schema of every version, oldest first."""
    found: list[tuple[bytes, Any]] = []
    for path in sorted((asset("schemas") / topic).glob("*.avsc")):
        schema = parse_schema(json.loads(path.read_text(encoding="utf-8")))
        found.append((_MARKER + bytes.fromhex(fingerprint(to_parsing_canonical_form(schema), "CRC-64-AVRO")), schema))
    return found


def encode(scan: Scan) -> bytes:
    """The message that a gateway sends, with the newest schema."""
    header, schema = _schemas(SCANS)[-1]
    body = io.BytesIO(header)
    body.seek(_HEADER)
    record = {name: getattr(scan, name) for name in Scan.__slots__}
    schemaless_writer(body, schema, {**record, "event_time": to_datetime(scan.event_time)})
    return body.getvalue()


class _BrokenMessageError(Exception):
    def __init__(self, code: RejectionCode, detail: str, fingerprint: int | None = None) -> None:
        super().__init__(detail)
        self.code, self.detail, self.fingerprint = code, detail, fingerprint


class ScanDecoder:
    version = "python-1"

    def __init__(self, topic: str) -> None:
        self._schemas = dict(_schemas(topic))
        self._newest = _schemas(topic)[-1][1]
        self._rules = json.loads((asset("schemas") / topic / "rules.json").read_text(encoding="utf-8"))
        self._policy = WindowPolicy()

    def decode(self, message: Message) -> Accepted | Rejected:
        try:
            return self._accepted(message)
        except _BrokenMessageError as broken:
            return Rejected(message, broken.code, broken.detail, broken.fingerprint)

    def _accepted(self, message: Message) -> Accepted:
        payload = message.payload
        if len(payload) > self._rules["max_bytes"]:
            raise _BrokenMessageError(RejectionCode.EVENT_TOO_LARGE, f"{len(payload)} bytes")
        header = payload[:_HEADER]
        if len(header) < _HEADER or not header.startswith(_MARKER):
            raise _BrokenMessageError(RejectionCode.MALFORMED_PAYLOAD, "not an Avro single object")
        number = int.from_bytes(header[len(_MARKER) :], "little", signed=True)
        if header not in self._schemas:
            raise _BrokenMessageError(RejectionCode.UNKNOWN_SCHEMA, f"no schema has the fingerprint {number}", number)
        try:
            record = cast("dict[str, Any]", schemaless_reader(io.BytesIO(payload[_HEADER:]), self._schemas[header], self._newest))
            record["event_time"] = from_datetime(record["event_time"])
        except Exception as error:  # the bytes come from outside: whatever they break is their fault
            raise _BrokenMessageError(RejectionCode.MALFORMED_PAYLOAD, f"{type(error).__name__}: {error}", number) from error
        self._check_rules(record, number)
        ahead = record["event_time"] - message.kafka_time
        if self._policy.is_from_the_future(record["event_time"], message.kafka_time):
            raise _BrokenMessageError(RejectionCode.EVENT_TIME_IN_FUTURE, f"{ahead / MINUTE:.1f} minutes ahead of its arrival", number)
        if -ahead > self._rules["max_age_days"] * DAY:
            raise _BrokenMessageError(RejectionCode.EVENT_TIME_TOO_OLD, f"{-ahead / DAY:.1f} days before its arrival", number)
        kind = ScanType(record.pop("event_type"))
        return Accepted(message, Scan(event_type=kind, **record), number)

    def _check_rules(self, record: Mapping[str, Any], number: int) -> None:
        rules, kind = self._rules, record["event_type"]
        for name in (*rules["required"], *rules["required_by_type"].get(kind, ())):
            if record[name] is None:
                raise _BrokenMessageError(RejectionCode.MISSING_FIELD, f"{kind} without {name}", number)
        for name, values in rules["allowed"].items():
            if record[name] not in values:
                raise _BrokenMessageError(RejectionCode.CONTRACT_VIOLATION, f"{name} is {record[name]!r}", number)
        for name, (least, most) in rules["ranges"].items():
            if record[name] is not None and not least <= record[name] <= most:
                raise _BrokenMessageError(RejectionCode.CONTRACT_VIOLATION, f"{name} is {record[name]} and goes from {least} to {most}", number)
