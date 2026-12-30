"""A source is loaded once, whatever happens halfway, and what does not follow its contract does not reach Silver."""

from __future__ import annotations

import json
from collections.abc import Iterator

import pytest
from sqlalchemy import create_engine, select, text

import atlas.ingestion.api as ingestion_api
from atlas.core.addresses import sqlite
from atlas.core.checks import red_checks
from atlas.core.clock import DAY, HOUR, ManualClock
from atlas.core.contracts import read_contract
from atlas.core.control import check_results, extraction_marks, task_runs
from atlas.core.errors import ConfigurationError, RefusedError
from atlas.core.keys import ingestion_key
from atlas.ingestion import runner
from atlas.ingestion.api import ingest, sources
from atlas.lake.api import migrate
from atlas.modules import Company, Ingestion, WorldSpec
from atlas.runtime import Runtime
from atlas.simulator.api import open_company

_: Ingestion = ingestion_api


@pytest.fixture
def company(runtime: Runtime, clock: ManualClock) -> Iterator[Company]:
    migrate(runtime)
    spec = WorldSpec(seed=11, start=clock.now() - 10 * DAY, days=11, parcels_per_day=30, live_from=clock.now())
    with open_company(spec, runtime.paths) as company:
        company.advance(runtime.events, clock.now())
        yield company


def _tables(runtime: Runtime) -> dict[str, int | None]:
    return {name: runtime.lake.head(name) for name in runtime.lake.names()}


def _mark(runtime: Runtime, source: str) -> str | None:
    with runtime.control.connect() as connection:
        return connection.scalar(select(extraction_marks.c.mark).where(extraction_marks.c.source == source))


def test_every_source_reaches_bronze_with_its_types_and_where_each_row_came_from(runtime: Runtime, company: Company, clock: ManualClock) -> None:
    assert sources() == ("orders", "rates", "scan_history")
    reports = {name: ingest(runtime, name) for name in sources()}
    assert {name: report.rejected for name, report in reports.items()} == {"orders": 0, "rates": 0, "scan_history": 0}
    assert reports["rates"].pieces == 2
    assert reports["scan_history"].rows == runtime.lake.read("bronze.scan_history").num_rows > 4000
    orders = runtime.lake.read("bronze.orders")
    assert orders.num_rows == reports["orders"].rows > 250
    assert orders.schema.names == [*(field.name for field in read_contract("orders").fields), "_batch_id", "_row", "_loaded_at"]
    assert set(orders["_batch_id"].to_pylist()) == {ingestion_key("orders", "1", f"/{clock.now()}")}
    assert set(orders["_row"].to_pylist()) == set(range(orders.num_rows))
    rates = runtime.lake.read("bronze.rates", where="parcel_type = 'pallet'")
    assert set(rates["late_penalty"].to_pylist()) == {75.0, 77.25}


def test_loading_again_changes_no_table(runtime: Runtime, company: Company) -> None:
    for name in sources():
        ingest(runtime, name)
    before = _tables(runtime)
    for name in sources():
        report = ingest(runtime, name)
        assert (report.rows, report.rejected) == (0, 0)
    assert _tables(runtime) == before


def test_every_version_of_an_order_that_was_seen_stays(runtime: Runtime, company: Company, clock: ManualClock) -> None:
    ingest(runtime, "orders")
    for _hour in range(24):
        clock.advance_to(clock.now() + HOUR)
        company.advance(runtime.events, clock.now())
        ingest(runtime, "orders")
    orders = runtime.lake.read("bronze.orders", columns=["parcel_id", "updated_at"]).to_pylist()
    assert len({(row["parcel_id"], row["updated_at"]) for row in orders}) == len(orders)
    assert len({row["parcel_id"] for row in orders}) < len(orders), "some order was corrected during the day, and its two versions are here"


def test_a_run_that_died_before_saving_its_mark_is_repeated_without_repeating_rows(runtime: Runtime, company: Company, monkeypatch: pytest.MonkeyPatch) -> None:
    def broken(*_: object) -> None:
        raise OSError("the power went out")

    with monkeypatch.context() as patch:
        patch.setattr(runner, "_save_mark", broken)
        with pytest.raises(OSError, match="power"):
            ingest(runtime, "rates")
    assert _mark(runtime, "rates") is None
    stored = runtime.lake.read("bronze.rates").num_rows
    assert stored == 5, "the first file had entered"
    report = ingest(runtime, "rates")
    assert (report.pieces, report.rows) == (2, 5), "the first file is offered again and recognised"
    assert runtime.lake.read("bronze.rates").num_rows == 10
    with runtime.control.connect() as connection:
        outcomes = connection.scalars(select(task_runs.c.outcome).where(task_runs.c.task == "ingestion.rates")).all()
    assert outcomes == ["failed", "done"]


def _spoil(runtime: Runtime, count: int) -> None:
    """Rows of a new price list in which some types of parcel do not exist."""
    kinds = ["envelope", "small", "medium", "large", "pallet"] * 8
    lines = [f"{'?' if i < count else kind};2020-01-{i // 5 + 1:02d};1,00;2,00;0,50" for i, kind in enumerate(kinds)]
    path = runtime.paths.feed / "rates" / "rates-9999.csv"
    path.write_text("parcel_type;valid_from;delivery_price;late_penalty;reassign_cost\n" + "\n".join(lines) + "\n", encoding="utf-8")


def _last_check(runtime: Runtime) -> tuple[bool, bool, float]:
    with runtime.control.connect() as connection:
        row = connection.execute(select(check_results).where(check_results.c.check == "contract.rates").order_by(check_results.c.id.desc())).first()
    assert row is not None
    return row.passed, row.blocking, row.observed


def test_a_few_wrong_rows_are_put_aside_and_the_rest_enter(runtime: Runtime, company: Company) -> None:
    _spoil(runtime, 2)
    report = ingest(runtime, "rates")
    assert (report.rows, report.rejected) == (10 + 38, 2)
    rejected = runtime.lake.read("bronze.batch_rejected").to_pylist()
    assert [(row["source"], row["_row"], row["error_code"]) for row in rejected] == [("rates", 0, "CONTRACT_VIOLATION"), ("rates", 1, "CONTRACT_VIOLATION")]
    assert json.loads(rejected[0]["payload"])["parcel_type"] == "?"
    assert "parcel_type" in rejected[0]["error_detail"]
    assert _last_check(runtime) == (True, True, 0.05)


def test_a_piece_with_too_many_wrong_rows_does_not_enter_until_somebody_fixes_it(runtime: Runtime, company: Company) -> None:
    ingest(runtime, "rates")
    mark, before = _mark(runtime, "rates"), runtime.lake.head("bronze.rates")
    _spoil(runtime, 3)
    with pytest.raises(RefusedError, match=r"rates-9999\.csv.*3 of 40"):
        ingest(runtime, "rates")
    assert (_mark(runtime, "rates"), runtime.lake.head("bronze.rates")) == (mark, before)
    assert _last_check(runtime) == (False, True, 3 / 40)
    _spoil(runtime, 0)
    assert ingest(runtime, "rates").rows == 40
    assert _last_check(runtime)[0]


def test_a_refused_piece_that_somebody_takes_away_stops_nothing_any_more(runtime: Runtime, company: Company) -> None:
    ingest(runtime, "rates")
    _spoil(runtime, 3)
    with pytest.raises(RefusedError):
        ingest(runtime, "rates")
    assert [red.check for red in red_checks(runtime.control)] == ["contract.rates"]
    (runtime.paths.feed / "rates" / "rates-9999.csv").unlink()
    assert ingest(runtime, "rates").pieces == 0
    assert red_checks(runtime.control) == ()


def test_a_source_that_changes_the_name_of_a_column_without_saying_it_is_stopped(runtime: Runtime, company: Company) -> None:
    ingest(runtime, "rates")
    path = runtime.paths.feed / "rates" / "rates-9999.csv"
    path.write_text("parcel_type;valid_from;delivery_price;fine;reassign_cost\nsmall;2020-01-01;1,00;2,00;0,50\n", encoding="utf-8")
    with pytest.raises(RefusedError, match="late_penalty"):
        ingest(runtime, "rates")


def test_a_wrong_row_that_is_read_again_because_of_the_overlap_is_noted_once(runtime: Runtime, company: Company, clock: ManualClock) -> None:
    engine = create_engine(sqlite(runtime.paths.feed / "company.db"))
    with engine.begin() as connection:
        connection.execute(text("update orders set distance_km = 4500 where parcel_id = (select max(parcel_id) from orders)"))
    engine.dispose()
    assert ingest(runtime, "orders").rejected == 1
    clock.advance_to(clock.now() + HOUR // 2)
    ingest(runtime, "orders")
    assert runtime.lake.read("bronze.batch_rejected").num_rows == 1


def test_an_order_whose_date_is_not_a_date_is_refused_by_the_name_of_its_source(runtime: Runtime, company: Company) -> None:
    """SQLite keeps any text in a column of dates, and its driver stops at the first one that it cannot read."""
    engine = create_engine(sqlite(runtime.paths.feed / "company.db"))
    with engine.begin() as connection:
        connection.execute(text("update orders set promised_at = 'tomorrow' where parcel_id = (select max(parcel_id) from orders)"))
    with pytest.raises(RefusedError, match="orders"):
        ingest(runtime, "orders")
    assert _mark(runtime, "orders") is None
    with engine.begin() as connection:
        connection.execute(text("update orders set promised_at = updated_at where promised_at = 'tomorrow'"))
    engine.dispose()
    assert ingest(runtime, "orders").rows > 250


def test_a_source_that_nobody_has_written_is_an_error(runtime: Runtime) -> None:
    with pytest.raises(ConfigurationError, match="weather"):
        ingest(runtime, "weather")
