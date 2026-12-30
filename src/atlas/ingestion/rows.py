"""Turns the rows of a source, which come as each driver gives them, into values with the types of the contract."""

from __future__ import annotations

import math
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Final
from zoneinfo import ZoneInfo

from atlas.core.clock import DAY, Micros, from_datetime
from atlas.core.contracts import ContractColumn, DataContract
from atlas.core.events import RejectionCode
from atlas.core.windows import WindowPolicy

_WHOLE: Final = re.compile(r"[+-]?\d+")
_LARGEST: Final = {"int32": 1 << 31, "int64": 1 << 63}
_POLICY: Final = WindowPolicy()


@dataclass(frozen=True, slots=True)
class Problem:
    code: RejectionCode
    detail: str


class _RejectedError(Exception):
    pass


class RowReader:
    def __init__(self, contract: DataContract, now: Micros) -> None:
        self._now = now
        self._columns = [(column, _CONVERT[column.kind]) for column in contract.columns]
        self._linked = [column for column in contract.columns if column.needs or column.not_after]
        self._header: tuple[str, ...] | None = None
        self._found: list[str | None] = []
        self.unknown = set[str]()
        """Columns that came and that the contract does not mention. They are not stored."""

    def __call__(self, row: Mapping[str, object]) -> list[object] | Problem:
        if (header := tuple(row)) != self._header:
            self._learn(header)
        values: list[object] = []
        for (column, convert), name in zip(self._columns, self._found, strict=True):
            value = None if name is None else row[name]
            if value is None or (not value and value == "" and column.kind != "string"):
                if column.required:
                    return Problem(RejectionCode.MISSING_FIELD, f"{column.name} has no value")
                values.append(None)
                continue
            try:
                value = convert(value, column)
            except (_RejectedError, ValueError, ArithmeticError):
                return Problem(RejectionCode.WRONG_TYPE, f"{column.name} is {value!r:.80}, which is not a valid {column.kind}")
            if broken := _broken(value, column):
                return Problem(RejectionCode.CONTRACT_VIOLATION, f"{column.name} is {value!r:.80}, {broken}")
            if column.oldest is not None and isinstance(value, datetime) and from_datetime(value) < self._now - column.oldest:
                return Problem(RejectionCode.EVENT_TIME_TOO_OLD, f"{column.name} is {value}, more than {column.oldest // DAY} days ago")
            values.append(value)
        return self._at_odds(values) or values

    def _at_odds(self, values: Sequence[object]) -> Problem | None:
        """What the value of a column asks of another one."""
        row = {column.name: value for (column, _), value in zip(self._columns, values, strict=True)} if self._linked else {}
        for column in self._linked:
            value, later = row[column.name], row[column.not_after or column.name]
            for name in column.needs.get(value, ()):
                if row[name] is None:
                    return Problem(RejectionCode.MISSING_FIELD, f"{name} has no value, and {column.name} is {value!r}")
            if isinstance(value, datetime) and isinstance(later, datetime) and _POLICY.is_from_the_future(from_datetime(value), from_datetime(later)):
                return Problem(RejectionCode.EVENT_TIME_IN_FUTURE, f"{column.name} is {value}, and {column.not_after} is {later}")
        return None

    def _learn(self, header: tuple[str, ...]) -> None:
        self._header = header
        self._found = [next((name for name in column.names if name in header), None) for column, _ in self._columns]
        self.unknown |= set(header) - {name for column, _ in self._columns for name in column.names}


def _broken(value: object, column: ContractColumn) -> str | None:
    if column.allowed and value not in column.allowed:
        return "which is not one of the admitted values"
    options = column.options
    if isinstance(value, str):
        if not options.get("minLength", 0) <= len(value) <= options.get("maxLength", math.inf):
            return f"with {len(value)} characters"
        if "pattern" in options and not re.search(options["pattern"], value):
            return f"which does not match {options['pattern']}"
    elif isinstance(value, int | float) and not options.get("minimum", -math.inf) <= value <= options.get("maximum", math.inf):
        return f"out of the range from {options.get('minimum', '-')} to {options.get('maximum', '-')}"
    return None


def _text(value: object, _: ContractColumn) -> str:
    if not isinstance(value, str):
        raise _RejectedError
    return value


def _integer(value: object, column: ContractColumn) -> int:
    whole = isinstance(value, float | Decimal) and value == value.__floor__()
    if isinstance(value, bool) or not (whole or isinstance(value, int) or (isinstance(value, str) and _WHOLE.fullmatch(value))):
        raise _RejectedError
    number = int(value)  # pyright: ignore[reportArgumentType]
    if not -_LARGEST[str(column.type)] <= number < _LARGEST[str(column.type)]:
        raise _RejectedError
    return number


def _number(value: object, _: ContractColumn) -> float:
    if isinstance(value, bool) or not isinstance(value, int | float | Decimal | str):
        raise _RejectedError
    number = float(value)
    if not math.isfinite(number):
        raise _RejectedError
    return number


def _boolean(value: object, _: ContractColumn) -> bool:
    known = {"true": True, "false": False}
    if isinstance(value, bool):
        return value
    if isinstance(value, str) and value.lower() in known:
        return known[value.lower()]
    raise _RejectedError


def _date(value: object, _: ContractColumn) -> date:
    if isinstance(value, str):
        return date.fromisoformat(value)
    if isinstance(value, date) and not isinstance(value, datetime):
        return value
    raise _RejectedError


def _timestamp(value: object, column: ContractColumn) -> datetime:
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    if not isinstance(value, datetime):
        raise _RejectedError
    if value.tzinfo is None:
        if "defaultTimezone" not in column.options:
            raise _RejectedError
        value = value.replace(tzinfo=ZoneInfo(column.options["defaultTimezone"]))
    return value.astimezone(UTC)


_CONVERT: Final[Mapping[str, Callable[[object, ContractColumn], object]]] = {
    "string": _text,
    "integer": _integer,
    "number": _number,
    "boolean": _boolean,
    "date": _date,
    "timestamp": _timestamp,
}
