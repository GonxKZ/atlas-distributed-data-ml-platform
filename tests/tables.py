"""Rows of the lake tables, written by hand."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence

import pyarrow as pa

from atlas.core.clock import to_datetime
from atlas.core.contracts import read_contract
from atlas.core.events import Scan
from atlas.core.ports import Lake
from atlas.core.tables import BUILT_TABLES, OTHER_TABLES, STREAM_TABLES, TableSpec, landing

SPECS: Mapping[str, TableSpec] = {spec.name: spec for spec in (*STREAM_TABLES, *OTHER_TABLES, *BUILT_TABLES)}
OLD_NAMES = {
    "event_id": "scan_id",
    "event_type": "scan_type",
    "event_time": "scanned_at",
    "hub_id": "depot_id",
    "scanner_id": "device_id",
    "courier_id": "driver_id",
    "parcel_id": "package_id",
}
"""How the system that the company had before calls each column of a scan."""


def landing_of(source: str) -> TableSpec:
    return landing(source, read_contract(source).fields)


def put(lake: Lake, spec: TableSpec, rows: Iterable[Mapping[str, object]]) -> int:
    """Append rows, creating the table if it is not there. What a row does not mention is empty."""
    lake.ensure(spec)
    full = [{name: row.get(name) for name in spec.schema.names} for row in rows]
    return lake.append(spec.name, pa.Table.from_pylist(full, schema=spec.schema))


def old_scans(lake: Lake, uploads: Sequence[tuple[int, Scan]]) -> None:
    """Leave readings in ``bronze.scan_history``, each one with the instant in which it was uploaded."""
    rows = [
        {OLD_NAMES[name]: getattr(scan, name) for name in OLD_NAMES}
        | {"scan_type": scan.event_type.value, "scanned_at": to_datetime(scan.event_time), "uploaded_at": to_datetime(uploaded)}
        | {"_batch_id": "by hand", "_row": number, "_loaded_at": to_datetime(uploaded)}
        for number, (uploaded, scan) in enumerate(uploads)
    ]
    put(lake, landing_of("scan_history"), rows)
