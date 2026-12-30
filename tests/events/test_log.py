"""The event log of the light profile: positions like those of Kafka, and nothing acknowledged that is not on disk."""

from __future__ import annotations

from pathlib import Path

import pytest

from atlas.core.clock import ManualClock
from atlas.core.errors import NotDeliveredError
from atlas.core.events import Position
from atlas.events.log import FileEventLog

T0 = 1_780_000_000_000_000


def _sent(log: FileEventLog, *payloads: bytes, partition: int = 0) -> None:
    for payload in payloads:
        log.send("scans", partition, b"k", payload, {"source": b"\xff"})
    log.flush(1)


def test_messages_come_back_in_order_with_their_position_and_arrival(tmp_path: Path) -> None:
    clock = ManualClock(T0)
    log = FileEventLog(tmp_path, clock)
    log.send("scans", 0, b"k", b"a\nb", {"source": b"\xff"})
    assert log.read("scans", {0: 0}, 10) == [], "a queued message has no position yet"
    log.flush(1)
    clock.advance_to(T0 + 5)
    _sent(log, b"c", partition=1)
    _sent(log, b"d")
    first, second, other = log.read("scans", {0: 0, 1: 0}, 10)
    assert (first.position, first.payload, first.key, first.kafka_time) == (Position("scans", 0, 0), b"a\nb", b"k", T0)
    assert first.headers == {"source": b"\xff"}
    assert (second.position.offset, second.kafka_time, other.position.partition) == (1, T0 + 5, 1)
    assert [message.payload for message in log.read("scans", {0: 1}, 10)] == [b"d"]
    assert log.read("another", {0: 0}, 10) == []


def test_every_partition_gets_its_share_of_the_limit(tmp_path: Path) -> None:
    log = FileEventLog(tmp_path, ManualClock(T0))
    _sent(log, *(bytes([n]) for n in range(9)))
    _sent(log, b"x", partition=1)
    assert [m.position.partition for m in log.read("scans", {0: 0, 1: 0}, 4)] == [0, 0, 1]


def test_another_process_goes_on_where_the_last_one_stopped(tmp_path: Path) -> None:
    clock = ManualClock(T0)
    first = FileEventLog(tmp_path, clock)
    first.send("scans", 0, b"k", b"a", {})
    first.close()
    file = next(tmp_path.rglob("*.log"))
    with file.open("ab") as handle:
        handle.write(b'[17, "6b", "to')  # a write that the power cut
    second = FileEventLog(tmp_path, clock)
    assert [m.payload for m in second.read("scans", {0: 0}, 10)] == [b"a"]
    _sent(second, b"b")
    assert [m.payload for m in FileEventLog(tmp_path, clock).read("scans", {0: 0}, 10)] == [b"a", b"b"]


def test_what_cannot_be_stored_is_not_acknowledged(tmp_path: Path) -> None:
    (tmp_path / "scans").write_text("a file where the folder of the topic should be")
    log = FileEventLog(tmp_path, ManualClock(T0))
    log.send("scans", 0, b"k", b"a", {})
    with pytest.raises(NotDeliveredError, match="1 message"):
        log.flush(1)
