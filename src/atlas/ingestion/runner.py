"""Loads the pieces of a source one by one. The mark moves after each piece is stored, so a run that dies is repeated."""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import replace

import pyarrow as pa
from sqlalchemy import insert, select, update

from atlas.core.checks import CheckResult, Dimension, red_checks, save_checks
from atlas.core.clock import Micros, to_datetime
from atlas.core.contracts import DataContract, read_contract
from atlas.core.control import extraction_marks
from atlas.core.errors import ConfigurationError, RefusedError
from atlas.core.keys import ingestion_key
from atlas.core.lineage import source, table
from atlas.core.plugins import discover
from atlas.core.ports import ByContent, Connector, Piece, Repeats
from atlas.core.tables import OTHER_TABLES, TableSpec, landing
from atlas.ingestion.rows import Problem, RowReader
from atlas.ingestion.settings import IngestionSettings
from atlas.modules import IngestionReport
from atlas.runtime import Runtime, step

_REJECTED = next(spec for spec in OTHER_TABLES if spec.name == "bronze.batch_rejected")

type _Bad = list[tuple[int, Problem, Mapping[str, object]]]


def connectors() -> dict[str, Connector]:
    return discover("atlas.sources.connectors", Connector)


def run(runtime: Runtime, name: str) -> IngestionReport:
    connector = connectors().get(name)
    if connector is None:
        raise ConfigurationError(f"no connector is called {name}")
    contract = read_contract(connector.contract)
    spec = landing(contract.table.removeprefix("bronze."), contract.fields, keep_days=contract.keep_days)
    with step(runtime, f"ingestion.{name}", inputs=[source(name)], outputs=[table(spec.name)]) as current:
        for needed in (spec, _REJECTED):
            runtime.lake.ensure(needed)
        now, mark = runtime.clock.now(), _read_mark(runtime, name)
        read = RowReader(contract, now)
        pieces = rows = rejected = 0
        for piece in connector.pieces(runtime.paths, mark, now):
            added, wrong = _store(runtime, connector, contract, spec, piece, read, now)
            mark = piece.mark
            _save_mark(runtime, name, mark, now)
            pieces, rows, rejected = pieces + 1, rows + added, rejected + wrong
        _forgive(runtime, name, now)
        current.outputs[:] = [table(spec.name, runtime.lake.head(spec.name))]
        current.rows = rows
        current.detail |= {"pieces": pieces, "rejected": rejected}
        if read.unknown:
            current.detail["unknown_columns"] = sorted(read.unknown)
        return IngestionReport(name, pieces, rows, rejected, mark)


def _store(runtime: Runtime, connector: Connector, contract: DataContract, spec: TableSpec, piece: Piece, read: RowReader, now: Micros) -> tuple[int, int]:
    """Put each row in its table and return how many are new in each of the two."""
    good: list[list[object]] = []
    bad: _Bad = []
    batch = ingestion_key(connector.name, connector.version, piece.identity)
    for number, row in enumerate(connector.read(runtime.paths, piece)):
        values = read(row)
        if isinstance(values, Problem):
            bad.append((number, values, row))
        else:
            good.append([*values, batch, number, to_datetime(now)])
    if total := len(good) + len(bad):
        _judge(runtime, connector, spec, piece, bad, total, now)
    wrong = _put_aside(runtime, connector, bad, batch, now) if bad else 0
    if not good:
        return 0, wrong
    arrays = [pa.array(values, type=field.type) for values, field in zip(zip(*good, strict=True), spec.schema, strict=True)]
    rows = pa.Table.from_arrays(arrays, schema=spec.schema)
    if connector.repeats is Repeats.SAME:
        return (rows.num_rows if runtime.lake.append_once(spec.name, rows, ByContent(batch)) else 0), wrong
    return runtime.lake.append_new(spec.name, rows, contract.key), wrong


def _judge(runtime: Runtime, connector: Connector, spec: TableSpec, piece: Piece, bad: _Bad, total: int, now: Micros) -> None:
    """Leave the result of the check, and refuse the piece if the source has clearly changed."""
    limit, share = IngestionSettings().rejected_share, len(bad) / total
    detail = f"{piece.identity}: {len(bad)} of {total} rows break the contract" + (f"; {bad[0][1].detail}" if bad else "")
    result = CheckResult(f"contract.{connector.name}", Dimension.VALIDITY, spec.name, share <= limit, True, detail, observed=share, limit=limit)
    save_checks(runtime.control, [result], now)
    if not result.passed:
        raise RefusedError(detail)


def _forgive(runtime: Runtime, name: str, now: Micros) -> None:
    """Everything that the source offers has entered, so a piece that was refused before is not there any more."""
    red = [check for check in red_checks(runtime.control) if check.check == f"contract.{name}"]
    save_checks(runtime.control, [replace(check, passed=True, detail="the piece that was refused has been taken away", observed=None) for check in red], now)


def _put_aside(runtime: Runtime, connector: Connector, bad: _Bad, batch: str, now: Micros) -> int:
    rows = [
        {
            "source": connector.name,
            "_batch_id": batch,
            "_row": number,
            "error_code": problem.code.value,
            "error_detail": problem.detail,
            "payload": json.dumps(dict(row), default=str, ensure_ascii=False),
            "_loaded_at": to_datetime(now),
        }
        for number, problem, row in bad
    ]
    if connector.repeats is Repeats.MAY_CHANGE:
        # The overlap brings the same row back in other pieces, so here a row is known by what it says.
        rows = [{**row, "_batch_id": ingestion_key(connector.name, connector.version, str(row["payload"])), "_row": 0} for row in rows]
    return runtime.lake.append_new(_REJECTED.name, pa.Table.from_pylist(rows, schema=_REJECTED.schema), _REJECTED.key)


def _read_mark(runtime: Runtime, name: str) -> str | None:
    with runtime.control.connect() as connection:
        return connection.scalar(select(extraction_marks.c.mark).where(extraction_marks.c.source == name))


def _save_mark(runtime: Runtime, name: str, mark: str, now: Micros) -> None:
    values = {"mark": mark, "updated_at": to_datetime(now)}
    with runtime.control.begin() as connection:
        if not connection.execute(update(extraction_marks).where(extraction_marks.c.source == name).values(values)).rowcount:
            connection.execute(insert(extraction_marks).values(source=name, **values))
