"""The contracts follow the standard, and what Atlas reads in them is what they say."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import jsonschema
import pyarrow as pa
import pytest
import yaml

from atlas.core.clock import DAY, HOUR
from atlas.core.contracts import read_contract
from atlas.core.errors import ConfigurationError
from atlas.core.predictions import ParcelType
from atlas.core.settings import asset
from atlas.core.tables import INSTANT, STREAM_TABLES
from atlas.features.matrix import PARCEL_TYPES

FILES = sorted(asset("contracts").glob("*/*.odcs.yaml"))


@pytest.mark.parametrize("path", FILES, ids=lambda path: path.name)
def test_a_contract_follows_the_official_schema(path: Path) -> None:
    schema = json.loads((asset("contracts") / "odcs-json-schema-v3.2.0.json").read_text(encoding="utf-8"))
    contract = yaml.safe_load(path.read_text(encoding="utf-8"))
    jsonschema.validate(contract, schema, cls=jsonschema.Draft201909Validator)
    assert contract["name"] == path.name.removesuffix(".odcs.yaml")
    broken = {**contract, "schema": [{"name": "x", "properties": [{"name": "y", "logicalType": "number", "logicalTypeOptions": {"minLength": 1}}]}]}
    with pytest.raises(jsonschema.ValidationError):
        jsonschema.validate(broken, schema, cls=jsonschema.Draft201909Validator)


def test_no_two_contracts_share_their_id() -> None:
    ids = [yaml.safe_load(path.read_text(encoding="utf-8"))["id"] for path in FILES]
    assert len(set(ids)) == len(ids) >= 4


def test_what_the_platform_needs_to_know_of_a_source() -> None:
    orders = read_contract("orders")
    assert (orders.table, orders.owner, orders.key) == ("bronze.orders", "company", ("parcel_id", "updated_at"))
    assert (orders.keep_days, orders.overlap, orders.latency) == (30, 2 * HOUR, 3 * HOUR)
    fields = {field.name: field for field in orders.fields}
    assert fields["hub_id"].type == pa.int32()
    assert fields["distance_km"].type == pa.float64()
    assert fields["updated_at"].type == INSTANT
    assert not any(field.nullable for field in orders.fields)
    history = read_contract("scan_history")
    assert {field.name for field in history.fields if field.nullable} == {"driver_id", "package_id"}
    assert (history.overlap, history.latency) == (0, None)
    rates = {column.name: column for column in read_contract("rates").columns}
    assert rates["late_penalty"].names == ("late_penalty", "delay_penalty")
    assert rates["valid_from"].type == pa.date32()
    assert read_contract("rates").keep_days * DAY > 9 * 365 * DAY


def test_a_contract_that_nobody_can_apply_is_refused(tmp_path: Path) -> None:
    text = (asset("contracts") / "batch" / "rates.odcs.yaml").read_text(encoding="utf-8")
    for wrong, reason in (
        (text.replace("logicalType: date", "logicalType: vector"), "vector"),
        (text.replace("property: retention", "property: something"), "retention"),
        (text.replace("primaryKey: true", "primaryKey: false"), "key"),
        ("name: rates\n", "schema"),
    ):
        path = tmp_path / "rates.odcs.yaml"
        path.write_text(wrong, encoding="utf-8")
        with pytest.raises(ConfigurationError, match=reason):
            read_contract("rates", tmp_path)
    with pytest.raises(ConfigurationError, match="nothing"):
        read_contract("nothing")


def _columns(path: str) -> dict[str, dict[str, Any]]:
    contract = yaml.safe_load((asset("contracts") / path).read_text(encoding="utf-8"))
    return {column["name"]: column for column in contract["schema"][0]["properties"]}


@pytest.mark.parametrize("source", ["orders", "rates"])
def test_the_types_of_parcel_are_the_same_everywhere(source: str) -> None:
    """The service refuses any other type, so one that only a contract knows would be a parcel that nobody can ask for."""
    kinds = _columns(f"batch/{source}.odcs.yaml")["parcel_type"]["enum"]
    assert [kind["value"] for kind in kinds] == list(ParcelType) == list(PARCEL_TYPES)


def test_the_contract_of_the_topic_says_the_same_as_its_schema_its_rules_and_its_table() -> None:
    columns = _columns("events/parcel.scans.odcs.yaml")
    folder = asset("schemas") / "parcel.scans"
    newest = json.loads(max(folder.glob("*.avsc")).read_text(encoding="utf-8"))
    rules = json.loads((folder / "rules.json").read_text(encoding="utf-8"))
    assert [field["name"] for field in newest["fields"]] == list(columns)
    assert [name for name, column in columns.items() if column["required"]] == rules["required"]
    assert [value["value"] for value in columns["event_type"]["enum"]] == rules["allowed"]["event_type"]
    limits = {name: column["logicalTypeOptions"] for name, column in columns.items() if column["logicalType"] == "integer"}
    assert {name: [limit["minimum"], limit["maximum"]] for name, limit in limits.items()} == rules["ranges"]
    assert columns["event_time"]["customProperties"] == [{"property": "oldestDays", "value": rules["max_age_days"]}]
    staging = next(spec for spec in STREAM_TABLES if spec.name == "staging.parcel_scans")
    assert list(columns) == staging.schema.names[: len(columns)]
    assert [name for name, column in columns.items() if not column["required"]] == [f.name for f in staging.schema if f.nullable]
