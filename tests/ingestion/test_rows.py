"""A row passes the contract and gets its types, or it is put aside with a reason that somebody can read."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal

import pytest

from atlas.core.clock import DAY, MINUTE, from_datetime, to_datetime
from atlas.core.contracts import read_contract
from atlas.core.events import RejectionCode
from atlas.ingestion.rows import Problem, RowReader

NOW = from_datetime(datetime(2026, 5, 28, tzinfo=UTC))

ORDER: dict[str, object] = {
    "parcel_id": "P1",
    "hub_id": 3,
    "courier_id": 7,
    "zone_id": 9,
    "parcel_type": "small",
    "distance_km": 4.5,
    "promised_at": datetime(2026, 5, 28, 12, 0, tzinfo=UTC),
    "created_at": datetime(2026, 5, 27, 12, 0),  # noqa: DTZ001 - SQLite gives them like this
    "updated_at": "2026-05-27T14:00:00+02:00",
}
SCAN: dict[str, object] = {
    "scan_id": "a",
    "scan_type": "loaded",
    "scanned_at": datetime(2026, 5, 1, 12, tzinfo=timezone(timedelta(hours=2))),
    "depot_id": 1,
    "device_id": "H01-S1",
    "driver_id": 7,
    "package_id": "P1",
    "uploaded_at": datetime(2026, 5, 1, 10, tzinfo=UTC),
}
RATE: dict[str, object] = {"parcel_type": "small", "valid_from": "2026-05-01", "delivery_price": "6.00", "late_penalty": "9.00", "reassign_cost": "3.20"}


def _reader(source: str) -> RowReader:
    return RowReader(read_contract(source), NOW)


def test_the_values_get_the_types_of_the_contract() -> None:
    read = _reader("orders")
    values = read(ORDER)
    assert not isinstance(values, Problem)
    assert values[:6] == ["P1", 3, 7, 9, "small", 4.5]
    noon = datetime(2026, 5, 27, 12, 0, tzinfo=UTC)
    assert values[7:] == [noon, noon], "a date without a zone is in UTC, because the contract says so"
    rate = _reader("rates")(RATE)
    assert rate == ["small", date(2026, 5, 1), 6.0, 9.0, 3.2]


def test_a_column_can_come_with_its_other_name() -> None:
    read = _reader("rates")
    renamed = {("delay_penalty" if name == "late_penalty" else name): value for name, value in RATE.items()}
    assert read(renamed) == read(RATE)


@pytest.mark.parametrize(
    ("column", "value", "code"),
    [
        ("parcel_id", None, RejectionCode.MISSING_FIELD),
        ("parcel_id", "", RejectionCode.CONTRACT_VIOLATION),
        ("parcel_id", "P" * 33, RejectionCode.CONTRACT_VIOLATION),
        ("parcel_id", 12, RejectionCode.WRONG_TYPE),
        ("hub_id", "three", RejectionCode.WRONG_TYPE),
        ("hub_id", 3.5, RejectionCode.WRONG_TYPE),
        ("hub_id", True, RejectionCode.WRONG_TYPE),
        ("hub_id", 0, RejectionCode.CONTRACT_VIOLATION),
        ("hub_id", 1 << 31, RejectionCode.WRONG_TYPE),
        ("distance_km", 4500, RejectionCode.CONTRACT_VIOLATION),
        ("distance_km", float("nan"), RejectionCode.WRONG_TYPE),
        ("distance_km", "near", RejectionCode.WRONG_TYPE),
        ("parcel_type", "gigantic", RejectionCode.CONTRACT_VIOLATION),
        ("promised_at", "tomorrow", RejectionCode.WRONG_TYPE),
        ("promised_at", 1_780_000_000, RejectionCode.WRONG_TYPE),
        ("promised_at", "0001-01-01T00:00:00+12:00", RejectionCode.WRONG_TYPE),
        ("promised_at", "9999-12-31T23:59:59-12:00", RejectionCode.WRONG_TYPE),
    ],
)
def test_a_value_that_breaks_the_contract_is_explained(column: str, value: object, code: RejectionCode) -> None:
    problem = _reader("orders")({**ORDER, column: value})
    assert isinstance(problem, Problem)
    assert problem.code is code
    assert column in problem.detail


def test_an_empty_text_is_a_missing_value_only_where_there_is_no_text() -> None:
    problem = _reader("rates")({**RATE, "reassign_cost": ""})
    assert isinstance(problem, Problem)
    assert problem.code is RejectionCode.MISSING_FIELD


def test_an_optional_column_can_be_empty_or_not_come() -> None:
    values = _reader("scan_history")({name: value for name, value in SCAN.items() if name != "package_id"} | {"scan_type": "incident", "driver_id": None})
    assert not isinstance(values, Problem)
    assert values[5:7] == [None, None]


def test_every_date_ends_up_in_utc() -> None:
    values = _reader("scan_history")(SCAN)
    assert not isinstance(values, Problem)
    scanned = values[2]
    assert isinstance(scanned, datetime)
    assert (scanned, scanned.tzinfo) == (datetime(2026, 5, 1, 10, tzinfo=UTC), UTC)


@pytest.mark.parametrize(
    ("changes", "code", "said"),
    [
        ({"driver_id": None}, RejectionCode.MISSING_FIELD, "driver_id"),
        ({"package_id": None, "scan_type": "delivered"}, RejectionCode.MISSING_FIELD, "package_id"),
        ({"scanned_at": to_datetime(NOW - 365 * DAY - 1)}, RejectionCode.EVENT_TIME_TOO_OLD, "scanned_at"),
        ({"scanned_at": datetime(1, 1, 1, tzinfo=UTC)}, RejectionCode.EVENT_TIME_TOO_OLD, "scanned_at"),
        ({"uploaded_at": datetime(1970, 1, 1, tzinfo=UTC)}, RejectionCode.EVENT_TIME_TOO_OLD, "uploaded_at"),
        ({"scanned_at": datetime(2026, 5, 1, 10, 5, 0, 1, tzinfo=UTC)}, RejectionCode.EVENT_TIME_IN_FUTURE, "uploaded_at"),
        ({"scanned_at": datetime(9999, 12, 31, tzinfo=UTC)}, RejectionCode.EVENT_TIME_IN_FUTURE, "uploaded_at"),
    ],
    ids=["a loading of nobody", "a delivery of nothing", "just too old", "of the year 1", "uploaded in 1970", "five minutes ahead", "of the year 9999"],
)
def test_an_old_scan_follows_the_rules_of_a_message(changes: dict[str, object], code: RejectionCode, said: str) -> None:
    """Otherwise what the stream refuses would come in through the files, and nobody can take it out of there."""
    problem = _reader("scan_history")(SCAN | changes)
    assert isinstance(problem, Problem)
    assert (problem.code, said in problem.detail) == (code, True)


def test_a_scan_at_the_limits_is_good() -> None:
    edge = to_datetime(NOW - 365 * DAY)
    assert not isinstance(_reader("scan_history")(SCAN | {"scanned_at": edge, "uploaded_at": edge}), Problem)
    assert not isinstance(_reader("scan_history")(SCAN | {"scanned_at": to_datetime(NOW + 5 * MINUTE), "uploaded_at": to_datetime(NOW)}), Problem)


@pytest.mark.parametrize("value", [Decimal("4.5"), "4.5", 4.5])
def test_numbers_come_in_the_forms_of_each_driver(value: object) -> None:
    values = _reader("orders")({**ORDER, "distance_km": value})
    assert not isinstance(values, Problem)
    assert values[5] == 4.5


def test_a_column_that_the_contract_does_not_know_is_ignored_and_remembered() -> None:
    read = _reader("orders")
    assert read({**ORDER, "colour": "red"}) == read(ORDER)
    assert read.unknown == {"colour"}
