"""What a message must be to count, and the code that it gets when it is not."""

from __future__ import annotations

import json
from dataclasses import replace

import pytest
from hypothesis import given
from hypothesis import strategies as st

from atlas.core.clock import DAY, MINUTE
from atlas.core.events import SCANS, Accepted, Message, Position, Rejected, RejectionCode, Scan, ScanType
from atlas.core.settings import asset
from atlas.events.avro import ScanDecoder, encode

T0 = 1_780_000_000_123_456
LOADED = Scan("e1", ScanType.LOADED, T0, 4, "H04-S1", 87, "P000123")
DECODER = ScanDecoder(SCANS)


def _message(payload: bytes, kafka_time: int = T0) -> Message:
    return Message(Position(SCANS, 4, 0), kafka_time, b"4", payload, {})


def _code(payload: bytes, kafka_time: int = T0) -> RejectionCode:
    result = DECODER.decode(_message(payload, kafka_time))
    assert isinstance(result, Rejected)
    assert result.detail
    return result.code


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
    assert _code(good, T0 - 5 * MINUTE - 1) is RejectionCode.EVENT_TIME_IN_FUTURE
    assert isinstance(DECODER.decode(_message(good, T0 - 5 * MINUTE)), Accepted)
    assert isinstance(DECODER.decode(_message(good, T0 + 30 * DAY)), Accepted), "a late scan is not a bad one"


def test_a_rejection_keeps_the_schema_when_it_is_known() -> None:
    rejected = DECODER.decode(_message(encode(replace(LOADED, parcel_id=None))))
    assert isinstance(rejected, Rejected)
    assert rejected.schema_fingerprint is not None
    assert "parcel_id" in rejected.detail


@given(st.binary(max_size=200))
def test_no_content_makes_the_decoder_fail(payload: bytes) -> None:
    DECODER.decode(_message(payload))
    DECODER.decode(_message(encode(LOADED)[:10] + payload))


def test_the_rules_only_name_fields_of_the_schema() -> None:
    folder = asset("schemas") / SCANS
    rules = json.loads((folder / "rules.json").read_text(encoding="utf-8"))
    fields = {field["name"] for field in json.loads((folder / "001.avsc").read_text(encoding="utf-8"))["fields"]}
    assert set(rules) == {"max_bytes", "required", "required_by_type", "ranges", "allowed"}
    assert {*rules["required"], *rules["ranges"], *rules["allowed"]} <= fields
    assert {name for names in rules["required_by_type"].values() for name in names} <= fields
    assert set(rules["allowed"]["event_type"]) == set(ScanType)
    assert set(rules["required_by_type"]) <= set(ScanType)
