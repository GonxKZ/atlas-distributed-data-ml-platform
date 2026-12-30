"""Reads the data contract of a batch source. The files follow ODCS 3.2.0 and ``contracts/README.md`` says what Atlas uses."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final

import pyarrow as pa
import yaml

from atlas.core.clock import DAY, HOUR, Micros
from atlas.core.errors import ConfigurationError
from atlas.core.settings import asset
from atlas.core.tables import INSTANT

_TYPES: Final[dict[str, pa.DataType]] = {
    "string": pa.string(),
    "integer": pa.int64(),
    "number": pa.float64(),
    "boolean": pa.bool_(),
    "date": pa.date32(),
    "timestamp": INSTANT,
}


@dataclass(frozen=True, slots=True)
class ContractColumn:
    name: str
    names: tuple[str, ...]
    """How the source may call it: its name first, and then its synonyms."""
    kind: str
    """Logical type of ODCS."""
    type: pa.DataType
    required: bool
    options: Mapping[str, Any]
    """``minimum``, ``maximum``, ``minLength``, ``maxLength``, ``pattern`` and ``defaultTimezone``, if they are there."""
    allowed: frozenset[object]
    """Empty if any value is fine."""
    oldest: Micros | None
    """How long before the reading a date can be."""
    not_after: str | None
    """Another column with a date that comes later, such as when a file was uploaded."""
    needs: Mapping[object, tuple[str, ...]]
    """By value of this column, the optional ones that a row with it cannot leave empty."""


@dataclass(frozen=True, slots=True)
class DataContract:
    source: str
    version: str
    owner: str
    table: str
    columns: tuple[ContractColumn, ...]
    key: tuple[str, ...]
    keep_days: int
    latency: Micros | None
    """How long the source may go without anything new. None if it does not grow."""
    overlap: Micros
    """How far back each reading starts, for sources that show old rows late."""

    @property
    def fields(self) -> tuple[pa.Field, ...]:
        return tuple(pa.field(column.name, column.type, nullable=not column.required) for column in self.columns)


def read_contract(source: str, folder: Path | None = None) -> DataContract:
    path = (folder or asset("contracts") / "batch") / f"{source}.odcs.yaml"
    try:
        content: dict[str, Any] = yaml.safe_load(path.read_text(encoding="utf-8"))
        (table,) = content["schema"]
        columns = tuple(_column(item) for item in table["properties"])
        _check_links(columns)
        agreed = {item["property"]: item["value"] * {"d": 24, "h": 1}[item["unit"]] for item in content["slaProperties"]}
        extra = _extra(content)
        return DataContract(
            content["name"],
            content["version"],
            content["team"]["name"],
            table["physicalName"],
            columns,
            _key(table["properties"]),
            agreed["retention"] // 24,
            agreed["latency"] * HOUR if "latency" in agreed else None,
            extra.get("readingOverlapHours", 0) * HOUR,
        )
    except OSError as error:
        raise ConfigurationError(f"the source {source} has no contract in {path.parent}") from error
    except (KeyError, TypeError, ValueError, yaml.YAMLError) as error:
        raise ConfigurationError(f"{path.name} cannot be applied: {type(error).__name__}: {error}") from error


def _extra(item: Mapping[str, Any]) -> dict[str, Any]:
    return {entry["property"]: entry["value"] for entry in item.get("customProperties", ())}


def _column(item: Mapping[str, Any]) -> ContractColumn:
    kind, options, extra = item["logicalType"], item.get("logicalTypeOptions", {}), _extra(item)
    return ContractColumn(
        item["name"],
        (item["name"], *(other["synonym"] for other in item.get("synonyms", ()))),
        kind,
        pa.int32() if options.get("format") == "i32" else _TYPES[kind],
        item.get("required", False),
        options,
        frozenset(value["value"] for value in item.get("enum", ())),
        extra["oldestDays"] * DAY if "oldestDays" in extra else None,
        extra.get("notAfter"),
        {value: tuple(names) for value, names in extra.get("requiredByValue", {}).items()},
    )


def _check_links(columns: Iterable[ContractColumn]) -> None:
    """A rule about a column that is not there, or about the date of one without dates, would never reject a row."""
    names, dates = {column.name for column in columns}, {column.name for column in columns if column.kind == "timestamp"}
    for column in columns:
        if missing := {name for needed in column.needs.values() for name in needed} - names:
            raise ValueError(f"{column.name} needs {', '.join(sorted(missing))}, which is not a column")
        dated = {column.name, column.not_after or column.name} if column.oldest is not None or column.not_after else set[str]()
        if dated - dates:
            raise ValueError(f"{column.name} has the limits of a date, and {', '.join(sorted(dated - dates))} is not a timestamp")


def _key(properties: Sequence[Mapping[str, Any]]) -> tuple[str, ...]:
    key = sorted((item["primaryKeyPosition"], item["name"]) for item in properties if item.get("primaryKey"))
    if not key:
        raise ValueError("no column is part of the key")
    return tuple(name for _, name in key)
