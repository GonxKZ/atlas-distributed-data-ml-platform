"""What a message must be to count, and the code that it gets when it is not."""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import UTC, datetime

import pyarrow as pa
import pytest
from hypothesis import given
from hypothesis import strategies as st

from atlas.core.clock import DAY, MINUTE, to_datetime
from atlas.core.events import SCANS, Accepted, Message, Position, Rejected, RejectionCode, Scan, ScanType
from atlas.core.settings import asset
from atlas.core.tables import STREAM_TABLES
from atlas.events.avro import ScanDecoder, encode
from tests.messages import SCHEMAS, wide

T0 = 1_780_000_000_123_456
LOADED = Scan("e1", ScanType.LOADED, T0, 4, "H04-S1", 87, "P000123")
DECODER = ScanDecoder(SCANS)
RULES = json.loads((asset("schemas") / SCANS / "rules.json").read_text(encoding="utf-8"))
STORED = next(spec.schema for spec in STREAM_TABLES if spec.name == "staging.parcel_scans")


def _message(payload: bytes, kafka_time: int = T0) -> Message:
    return Message(Position(SCANS, 4, 0), kafka_time, b"4", payload, {})


def _code(payload: bytes, kafka_time: int = T0) -> RejectionCode:
    result = DECODER.decode(_message(payload, kafka_time))
    assert isinstance(result, Rejected)
    assert result.detail
    return result.code


def _decode(payload: bytes, kafka_time: int = T0) -> Accepted | Rejected:
    """Whatever is accepted has to fit in its table: a row that cannot be written would stop all the ones that come after it."""
    result = DECODER.decode(_message(payload, kafka_time))
    if isinstance(result, Accepted):
        row = {name: getattr(result.scan, name) for name in Scan.__slots__}
        pa.Table.from_pylist([row], schema=pa.schema([STORED.field(name) for name in row])).to_pylist()
    return result


@pytest.mark.parametrize("scan", [LOADED, Scan("e2", ScanType.HEARTBEAT, T0, 12, "gateway")])
def test_a_scan_comes_out_as_it_went_in(scan: Scan) -> None:
    payload = encode(scan)
    result = DECODER.decode(_message(payload))
    assert isinstance(result, Accepted)
    assert result.scan == scan
    assert payload[:2] == b"\xc3\x01"
    assert result.schema_fingerprint == int.from_bytes(payload[2:10], "little", signed=True)


def test_every_reason_to_reject_a_message_has_its_code() -> None:
    good = encode(LOADED)
    assert _code(b"") is RejectionCode.MALFORMED_PAYLOAD
    assert _code(b'{"event_id": "e1"}') is RejectionCode.MALFORMED_PAYLOAD
    assert _code(good[:-4]) is RejectionCode.MALFORMED_PAYLOAD
    assert _code(good[:2] + bytes(8) + good[10:]) is RejectionCode.UNKNOWN_SCHEMA
    assert _code(good + bytes(65_536)) is RejectionCode.EVENT_TOO_LARGE
    assert _code(encode(replace(LOADED, courier_id=None))) is RejectionCode.MISSING_FIELD
    assert _code(encode(replace(LOADED, hub_id=0))) is RejectionCode.CONTRACT_VIOLATION
    assert _code(encode(replace(LOADED, courier_id=0))) is RejectionCode.CONTRACT_VIOLATION
    assert _code(wide(LOADED, courier_id=3_000_000_000)) is RejectionCode.CONTRACT_VIOLATION
    assert _code(good, T0 - 5 * MINUTE - 1) is RejectionCode.EVENT_TIME_IN_FUTURE
    assert isinstance(DECODER.decode(_message(good, T0 - 5 * MINUTE)), Accepted)
    assert isinstance(DECODER.decode(_message(good, T0 + 180 * DAY)), Accepted), "a late scan is not a bad one"
    assert _code(good, T0 + 180 * DAY + 1) is RejectionCode.EVENT_TIME_TOO_OLD


def test_a_rejection_keeps_the_schema_when_it_is_known() -> None:
    rejected = DECODER.decode(_message(encode(replace(LOADED, parcel_id=None))))
    assert isinstance(rejected, Rejected)
    assert rejected.schema_fingerprint is not None
    assert "parcel_id" in rejected.detail


@given(st.binary(max_size=200))
def test_no_content_makes_the_decoder_fail(payload: bytes) -> None:
    _decode(payload)
    _decode(encode(LOADED)[:10] + payload)


@given(
    hub=st.integers(-(1 << 63), (1 << 63) - 1) | st.integers(1, 1_000_000),
    courier=st.none() | st.integers(-(1 << 63), (1 << 63) - 1) | st.integers(1, (1 << 31) - 1),
    kind=st.sampled_from([*ScanType, "lost"]),
    parcel=st.none() | st.text("\0 añ€\U0001f600"),
    at=st.datetimes(max_value=to_datetime(T0).replace(tzinfo=None)),
)
def test_no_message_that_is_accepted_stops_the_ones_behind_it(hub: int, courier: int | None, kind: str, parcel: str | None, at: datetime) -> None:
    _decode(wide(LOADED, hub_id=hub, courier_id=courier, event_type=kind, parcel_id=parcel))
    _decode(wide(LOADED, event_time=at.replace(tzinfo=UTC)))


def test_every_whole_number_of_a_message_has_its_limits() -> None:
    """Without them a message of 64 bits would pass, and it does not fit in the tables."""
    for path in SCHEMAS:
        numbers = {field["name"] for field in json.loads(path.read_text(encoding="utf-8"))["fields"] if "int" in field["type"]}
        assert numbers <= RULES["ranges"].keys(), path.name
    for name, (least, most) in RULES["ranges"].items():
        assert least >= 1
        assert most < 1 << (31 if STORED.field(name).type == pa.int32() else 63), name


def test_the_rules_only_name_fields_of_the_schema() -> None:
    fields = {field["name"] for field in json.loads(SCHEMAS[0].read_text(encoding="utf-8"))["fields"]}
    assert set(RULES) == {"max_bytes", "max_age_days", "required", "required_by_type", "ranges", "allowed"}
    assert {*RULES["required"], *RULES["ranges"], *RULES["allowed"]} <= fields
    assert {name for names in RULES["required_by_type"].values() for name in names} <= fields
    assert set(RULES["allowed"]["event_type"]) == set(ScanType)
    assert set(RULES["required_by_type"]) <= set(ScanType)
