"""What travels through Kafka, before and after decoding."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Final, Protocol

from atlas.core.clock import Micros

SCANS: Final = "parcel.scans"
"""Topic of the parcel scans, and folder of its schemas."""
PARTITIONS: Final = 6
"""The scans of a hub always go to partition ``hub_id % PARTITIONS``, so they keep their order."""


class RejectionCode(StrEnum):
    """Why a message did not pass. Stable: codes can be added, never renamed."""

    MALFORMED_PAYLOAD = "MALFORMED_PAYLOAD"
    UNKNOWN_SCHEMA = "UNKNOWN_SCHEMA"
    MISSING_FIELD = "MISSING_FIELD"
    WRONG_TYPE = "WRONG_TYPE"
    CONTRACT_VIOLATION = "CONTRACT_VIOLATION"
    EVENT_TIME_IN_FUTURE = "EVENT_TIME_IN_FUTURE"
    EVENT_TIME_TOO_OLD = "EVENT_TIME_TOO_OLD"
    EVENT_TOO_LARGE = "EVENT_TOO_LARGE"


class ScanType(StrEnum):
    LOADED = "loaded"
    OUT_FOR_DELIVERY = "out_for_delivery"
    INCIDENT = "incident"
    DELIVERED = "delivered"
    FAILED = "failed"
    HEARTBEAT = "heartbeat"
    """The gateway of a hub is alive. It moves event time and opens empty windows, and counts as nothing."""


@dataclass(frozen=True, slots=True, order=True)
class Position:
    topic: str
    partition: int
    offset: int


@dataclass(frozen=True, slots=True)
class Message:
    """One Kafka record. ``kafka_time`` is set by the broker, so a wrong clock at the source cannot hide itself."""

    position: Position
    kafka_time: Micros
    key: bytes | None
    payload: bytes
    headers: Mapping[str, bytes]


@dataclass(frozen=True, slots=True)
class Scan:
    """A parcel scan or a heartbeat, as the contract ``parcel.scans`` describes it."""

    event_id: str
    event_type: ScanType
    event_time: Micros
    hub_id: int
    scanner_id: str
    courier_id: int | None = None
    parcel_id: str | None = None


@dataclass(frozen=True, slots=True)
class Accepted:
    message: Message
    scan: Scan
    schema_fingerprint: int


@dataclass(frozen=True, slots=True)
class Rejected:
    message: Message
    code: RejectionCode
    detail: str
    schema_fingerprint: int | None = None


class Decoder(Protocol):
    """Never raises because of the content of a message and never calls another service."""

    version: str

    def decode(self, message: Message) -> Accepted | Rejected: ...
