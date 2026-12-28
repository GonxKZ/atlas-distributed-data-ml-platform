"""A row passes the contract and gets its types, or it is put aside with a reason that somebody can read."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal

import pytest

from atlas.core.contracts import read_contract
from atlas.core.events import RejectionCode
from atlas.ingestion.rows import Problem, RowReader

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
RATE: dict[str, object] = {"parcel_type": "small", "valid_from": "2026-05-01", "delivery_price": "6.00", "late_penalty": "9.00", "reassign_cost": "3.20"}


def test_the_values_get_the_types_of_the_contract() -> None:
    read = RowReader(read_contract("orders"))
    values = read(ORDER)
    assert not isinstance(values, Problem)
    assert values[:6] == ["P1", 3, 7, 9, "small", 4.5]
    noon = datetime(2026, 5, 27, 12, 0, tzinfo=UTC)
    assert values[7:] == [noon, noon], "a date without a zone is in UTC, because the contract says so"
    rate = RowReader(read_contract("rates"))(RATE)
    assert rate == ["small", date(2026, 5, 1), 6.0, 9.0, 3.2]


def test_a_column_can_come_with_its_other_name() -> None:
    read = RowReader(read_contract("rates"))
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
    ],
)
def test_a_value_that_breaks_the_contract_is_explained(column: str, value: object, code: RejectionCode) -> None:
    problem = RowReader(read_contract("orders"))({**ORDER, column: value})
    assert isinstance(problem, Problem)
    assert problem.code is code
    assert column in problem.detail


def test_an_empty_text_is_a_missing_value_only_where_there_is_no_text() -> None:
    problem = RowReader(read_contract("rates"))({**RATE, "reassign_cost": ""})
    assert isinstance(problem, Problem)
    assert problem.code is RejectionCode.MISSING_FIELD


def test_an_optional_column_can_be_empty_or_not_come() -> None:
    history = {
        "scan_id": "a",
        "scan_type": "incident",
        "scanned_at": datetime(2026, 5, 1, tzinfo=timezone(timedelta(hours=2))),
        "depot_id": 1,
        "device_id": "H01-S1",
        "uploaded_at": datetime(2026, 5, 1, tzinfo=UTC),
    }
    read = RowReader(read_contract("scan_history"))
    values = read({**history, "driver_id": None})
    assert not isinstance(values, Problem)
    assert values[5:7] == [None, None]


@pytest.mark.parametrize("value", [Decimal("4.5"), "4.5", 4.5])
def test_numbers_come_in_the_forms_of_each_driver(value: object) -> None:
    values = RowReader(read_contract("orders"))({**ORDER, "distance_km": value})
    assert not isinstance(values, Problem)
    assert values[5] == 4.5


def test_a_column_that_the_contract_does_not_know_is_ignored_and_remembered() -> None:
    read = RowReader(read_contract("orders"))
    assert read({**ORDER, "colour": "red"}) == read(ORDER)
    assert read.unknown == {"colour"}
