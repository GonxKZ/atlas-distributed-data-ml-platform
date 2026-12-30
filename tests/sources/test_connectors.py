"""A connector knows the format of its source and where it stopped. It does not judge the rows."""

from __future__ import annotations

import io
import os
from collections.abc import Callable, Iterator
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from typing import cast

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from atlas.core.addresses import sqlite
from atlas.core.clock import DAY, HOUR, MINUTE, ManualClock, Micros, from_datetime, to_datetime, utc_day
from atlas.core.errors import ConfigurationError, RefusedError
from atlas.core.plugins import discover
from atlas.core.ports import Connector, Piece, Repeats
from atlas.core.settings import Paths
from atlas.modules import Company, WorldSpec
from atlas.runtime import Runtime
from atlas.simulator.api import open_company
from atlas.sources.settings import SourceSettings

CONNECTORS = discover("atlas.sources.connectors", Connector)


@pytest.fixture
def spec(clock: ManualClock) -> WorldSpec:
    return WorldSpec(seed=11, start=clock.now() - 10 * DAY, days=11, parcels_per_day=30, live_from=clock.now())


@pytest.fixture
def company(runtime: Runtime, spec: WorldSpec) -> Iterator[Company]:
    with open_company(spec, runtime.paths) as company:
        yield company


def _pieces(name: str, paths: Paths, mark: str | None, now: Micros) -> list[Piece]:
    return list(CONNECTORS[name].pieces(paths, mark, now))


def test_these_are_the_sources_of_the_light_run() -> None:
    assert CONNECTORS.keys() == {"orders", "rates", "scan_history"}
    assert [CONNECTORS[name].repeats for name in ("orders", "rates", "scan_history")] == [Repeats.MAY_CHANGE, Repeats.SAME, Repeats.SAME]


def test_the_orders_are_read_again_with_the_overlap_of_their_contract(runtime: Runtime, company: Company, spec: WorldSpec) -> None:
    connector, now = CONNECTORS["orders"], spec.live_from
    company.advance(runtime.events, now)
    (everything,) = _pieces("orders", runtime.paths, None, now)
    rows = list(connector.read(runtime.paths, everything))
    assert len(rows) > 250
    dates = [str(row["updated_at"]) for row in rows]
    assert dates == sorted(dates)
    assert isinstance(rows[0]["updated_at"], datetime)
    (again,) = _pieces("orders", runtime.paths, everything.mark, now + HOUR)
    company.advance(runtime.events, now + HOUR)
    late = {str(row["parcel_id"]) for row in connector.read(runtime.paths, again)}
    since = str(to_datetime(now - 2 * HOUR).replace(tzinfo=None))
    assert late > {str(row["parcel_id"]) for row in rows if str(row["updated_at"]) >= since}, "what was seen in the overlap comes again"


def test_a_row_that_a_long_transaction_hid_is_not_lost(runtime: Runtime, company: Company, spec: WorldSpec) -> None:
    """Every order, read hour by hour, although some are visible 90 minutes after their date."""
    connector, mark, now, seen = CONNECTORS["orders"], None, spec.start, set[str]()
    for hour in range(0, 10 * 24 + 1, 3):
        now = spec.start + hour * HOUR
        company.advance(runtime.events, now)
        for piece in _pieces("orders", runtime.paths, mark, now):
            seen |= {str(row["parcel_id"]) for row in connector.read(runtime.paths, piece)}
            mark = piece.mark
    (whole,) = _pieces("orders", runtime.paths, None, now)
    assert seen == {str(row["parcel_id"]) for row in connector.read(runtime.paths, whole)}


def test_the_price_list_keeps_the_names_of_its_file_and_loses_its_decimal_commas(runtime: Runtime, company: Company, spec: WorldSpec) -> None:
    company.advance(runtime.events, spec.live_from)
    old, new = _pieces("rates", runtime.paths, None, spec.live_from)
    first, second = (list(CONNECTORS["rates"].read(runtime.paths, piece)) for piece in (old, new))
    assert first[4]["parcel_type"] == "pallet"
    assert (first[4]["late_penalty"], second[4]["delay_penalty"]) == ("75.00", "77.25")
    assert first[0]["valid_from"] == str(utc_day(spec.start))


def test_a_file_is_offered_until_it_has_been_stored(runtime: Runtime, company: Company, spec: WorldSpec) -> None:
    company.advance(runtime.events, spec.live_from)
    first, second = _pieces("rates", runtime.paths, None, spec.live_from)
    assert _pieces("rates", runtime.paths, first.mark, spec.live_from) == [second]
    assert _pieces("rates", runtime.paths, second.mark, spec.live_from) == []


def test_a_file_that_changes_or_that_arrives_late_is_offered_too(runtime: Runtime, company: Company, spec: WorldSpec) -> None:
    company.advance(runtime.events, spec.live_from)
    before = _pieces("rates", runtime.paths, None, spec.live_from)
    folder = runtime.paths.feed / "rates"
    (folder / "rates-2020-01-01.csv").write_text("parcel_type;valid_from\n", encoding="utf-8")
    after = _pieces("rates", runtime.paths, before[-1].mark, spec.live_from)
    assert [piece.identity for piece in after][1:] == [piece.identity for piece in before], "its rows are recognised by their digest"
    newest = sorted(folder.iterdir())[-1]
    newest.write_text(newest.read_text(encoding="utf-8").replace("77,25", "78,00"), encoding="utf-8")
    (changed,) = _pieces("rates", runtime.paths, after[-2].mark, spec.live_from)
    assert changed.identity != before[-1].identity
    assert list(CONNECTORS["rates"].read(runtime.paths, changed))[4]["delay_penalty"] == "78.00"


def test_a_piece_whose_file_changed_after_it_was_offered_is_not_read(runtime: Runtime, company: Company, spec: WorldSpec) -> None:
    company.advance(runtime.events, spec.live_from)
    piece = _pieces("rates", runtime.paths, None, spec.live_from)[0]
    path = min((runtime.paths.feed / "rates").iterdir())
    path.write_text("another;file\n", encoding="utf-8")
    with pytest.raises(ConfigurationError, match="changed"):
        list(CONNECTORS["rates"].read(runtime.paths, piece))


def test_the_old_readings_come_file_by_file(runtime: Runtime, company: Company, spec: WorldSpec) -> None:
    pieces = _pieces("scan_history", runtime.paths, None, spec.live_from)
    rows = [row for piece in pieces for row in CONNECTORS["scan_history"].read(runtime.paths, piece)]
    assert len(pieces) == 2
    assert all(from_datetime(cast("datetime", row["uploaded_at"])) < spec.live_from for row in rows)


def test_without_its_files_a_source_says_so(tmp_path: Path) -> None:
    for name in CONNECTORS:
        with pytest.raises(ConfigurationError, match="company"):
            _pieces(name, Paths(tmp_path), None, MINUTE)


def test_the_address_of_the_database_is_a_secret(monkeypatch: pytest.MonkeyPatch, runtime: Runtime, company: Company, spec: WorldSpec) -> None:
    company.advance(runtime.events, spec.live_from)
    elsewhere = replace(runtime.paths, home=runtime.paths.home / "empty")
    monkeypatch.setenv("ATLAS_SOURCES_COMPANY_URL", sqlite(runtime.paths.feed / "company.db"))
    assert "company.db" not in str(SourceSettings())
    (piece,) = _pieces("orders", elsewhere, None, spec.live_from)
    assert list(CONNECTORS["orders"].read(elsewhere, piece))


@pytest.mark.parametrize(
    "address",
    ["nonsense", "unknown://atlas:hunter2@db/company", "mysql://atlas:hunter2@db/company", "postgresql://atlas:hunter2@db:port/company"],
    ids=["not an address", "no such database", "without its driver", "a port that is not a number"],
)
def test_an_address_that_leads_nowhere_is_an_error_of_configuration(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, address: str) -> None:
    monkeypatch.setenv("ATLAS_SOURCES_COMPANY_URL", address)
    (piece,) = _pieces("orders", Paths(tmp_path), None, MINUTE)
    with pytest.raises(ConfigurationError, match="ATLAS_SOURCES_COMPANY_URL") as error:
        list(CONNECTORS["orders"].read(Paths(tmp_path), piece))
    assert "hunter2" not in str(error.value)


def _left(home: Path, source: str) -> Path:
    """Where somebody from outside leaves a file for that source."""
    (home / "feed" / source).mkdir(parents=True)
    return home / "feed" / source / "from-outside"


NOT_FILES: dict[str, Callable[[Path], None]] = {"link": lambda path: path.symlink_to("/etc/hostname"), "folder": Path.mkdir, "pipe": os.mkfifo}


@pytest.mark.parametrize("what", NOT_FILES)
def test_what_is_not_a_plain_file_is_refused(tmp_path: Path, what: str) -> None:
    """A link could bring any file that Atlas is able to read, and a pipe would keep it waiting for ever."""
    NOT_FILES[what](_left(tmp_path, "rates"))
    with pytest.raises(RefusedError, match="from-outside"):
        _pieces("rates", Paths(tmp_path), None, MINUTE)


@pytest.mark.parametrize("what", NOT_FILES)
def test_a_file_that_becomes_something_else_after_it_was_offered_is_not_read(tmp_path: Path, what: str) -> None:
    """Every piece is offered before the first one is read, so somebody has time to change the others."""
    file = _left(tmp_path, "rates")
    file.write_text("parcel_type\n", encoding="utf-8")
    (piece,) = _pieces("rates", Paths(tmp_path), None, MINUTE)
    file.unlink()
    NOT_FILES[what](file)
    with pytest.raises(RefusedError, match="from-outside"):
        list(CONNECTORS["rates"].read(Paths(tmp_path), piece))


def test_a_file_that_grows_after_it_was_offered_is_not_read(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    file = _left(tmp_path, "rates")
    file.write_text("parcel_type\n", encoding="utf-8")
    (piece,) = _pieces("rates", Paths(tmp_path), None, MINUTE)
    monkeypatch.setenv("ATLAS_SOURCES_LARGEST_FILE_MB", "1")
    with file.open("wb") as empty:
        empty.truncate((1 << 20) + 1)
    with pytest.raises(RefusedError, match=r"from-outside.*ATLAS_SOURCES_LARGEST_FILE_MB"):
        list(CONNECTORS["rates"].read(Paths(tmp_path), piece))


def test_a_file_that_would_not_fit_in_memory_is_not_read(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    file = _left(tmp_path, "rates")
    monkeypatch.setenv("ATLAS_SOURCES_LARGEST_FILE_MB", "1")
    with file.open("wb") as empty:
        empty.truncate(1 << 20)
    assert len(_pieces("rates", Paths(tmp_path), None, MINUTE)) == 1
    with file.open("wb") as empty:
        empty.truncate((1 << 20) + 1)
    with pytest.raises(RefusedError, match=r"from-outside.*ATLAS_SOURCES_LARGEST_FILE_MB"):
        _pieces("rates", Paths(tmp_path), None, MINUTE)


def test_a_file_whose_name_is_not_text_is_refused_by_its_name(tmp_path: Path) -> None:
    """For Linux a name is any bytes, and these ones are of nobody's alphabet."""
    file = _left(tmp_path, "rates")
    os.close(os.open(os.fsencode(file) + b"-\xff", os.O_CREAT))
    with pytest.raises(RefusedError, match=r"from-outside-\\udcff") as error:
        _pieces("rates", Paths(tmp_path), None, MINUTE)
    str(error.value).encode()


def _dated(instant: int, zone: str) -> bytes:
    file = io.BytesIO()
    pq.write_table(pa.table({"scanned_at": pa.array([instant], pa.timestamp("us", tz=zone))}), file)  # pyright: ignore[reportUnknownMemberType]
    return file.getvalue()


@pytest.mark.parametrize(
    ("name", "content"),
    [
        ("rates", b"parcel_type\n\xff\xfe"),
        ("rates", b"parcel_type\n" + b"x" * 200_000),
        ("rates", b"parcel_type;valid_from\nsmall;2020-01-01;3,50"),
        ("scan_history", b"a;b\n1;2"),
        ("scan_history", b"PAR1 and nothing else PAR1"),
        ("scan_history", b""),
        ("scan_history", _dated(253_402_300_800_000_000, "UTC")),
        ("scan_history", _dated(0, "Mars/Phobos")),
    ],
    ids=["another encoding", "an endless value", "more values than columns", "not Parquet", "almost Parquet", "empty", "the year 10000", "nobody's time zone"],
)
def test_a_file_that_nobody_can_read_is_refused_by_its_name(tmp_path: Path, name: str, content: bytes) -> None:
    _left(tmp_path, name).write_bytes(content)
    (piece,) = _pieces(name, Paths(tmp_path), None, MINUTE)
    with pytest.raises(RefusedError, match="from-outside"):
        list(CONNECTORS[name].read(Paths(tmp_path), piece))
