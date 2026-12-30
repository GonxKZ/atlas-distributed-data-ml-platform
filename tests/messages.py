"""Messages of a gateway, written by hand."""

from __future__ import annotations

import io
import json

from fastavro import parse_schema, schemaless_writer  # pyright: ignore[reportUnknownVariableType] - it takes any file

from atlas.core.clock import to_datetime
from atlas.core.events import SCANS, Scan
from atlas.core.settings import asset
from atlas.events.api import encode

SCHEMAS = sorted((asset("schemas") / SCANS).glob("*.avsc"))


def wide(scan: Scan, **changes: object) -> bytes:
    """A message whose whole numbers can take 64 bits. Avro writes both sizes alike, so its header says that they take 32."""
    schema = parse_schema(json.loads(SCHEMAS[-1].read_text(encoding="utf-8").replace('"int"', '"long"')))
    body = io.BytesIO()
    schemaless_writer(body, schema, {name: getattr(scan, name) for name in Scan.__slots__} | {"event_time": to_datetime(scan.event_time)} | changes)
    return encode(scan)[:10] + body.getvalue()
