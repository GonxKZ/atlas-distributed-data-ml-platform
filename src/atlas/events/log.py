"""The event log of the light profile: one file per partition, one line per message, and the same positions as Kafka."""

from __future__ import annotations

import json
import os
from collections import defaultdict
from collections.abc import Iterator, Mapping, Sequence
from pathlib import Path
from typing import Final

from atlas.core.clock import Clock
from atlas.core.errors import NotDeliveredError
from atlas.core.events import Message, Position

QUEUE_LIMIT: Final = 10_000
"""Messages in memory. With more, ``send`` waits until they are on disk."""


class FileEventLog:
    """For one process. The arrival of a message is the time of the platform clock when it was sent."""

    def __init__(self, folder: Path, clock: Clock) -> None:
        self._folder, self._clock = folder, clock
        self._queue: list[tuple[str, int, bytes]] = []
        self._starts: dict[tuple[str, int], list[int]] = {}
        """First byte of every message, and the first free one at the end."""

    def send(self, topic: str, partition: int, key: bytes, payload: bytes, headers: Mapping[str, bytes]) -> None:
        line = json.dumps([self._clock.now(), key.hex(), payload.hex(), {name: value.hex() for name, value in headers.items()}])
        self._queue.append((topic, partition, line.encode() + b"\n"))
        if len(self._queue) >= QUEUE_LIMIT:
            self.flush(0)

    def flush(self, timeout_s: float) -> None:
        """A disk answers at once, so nothing here waits for ``timeout_s``. The messages of a failed call are forgotten: their source sends them again."""
        queue, self._queue = self._queue, []
        lines: defaultdict[tuple[str, int], list[bytes]] = defaultdict(list)
        for topic, partition, line in queue:
            lines[topic, partition].append(line)
        left = len(queue)
        for (topic, partition), waiting in lines.items():
            try:
                self._store(topic, partition, waiting)
            except OSError as error:
                raise NotDeliveredError(f"{left} message(s) of {topic} were not stored: {error}") from error
            left -= len(waiting)

    def read(self, topic: str, since: Mapping[int, int], limit: int) -> Sequence[Message]:
        """At most ``limit`` messages, with the same share for every partition."""
        share = max(1, limit // max(1, len(since)))
        return [message for partition, offset in sorted(since.items()) for message in self._messages(topic, partition, offset, share)]

    def close(self) -> None:
        self.flush(0)

    def _path(self, topic: str, partition: int) -> Path:
        return self._folder / topic / f"{partition}.log"

    def _store(self, topic: str, partition: int, lines: Sequence[bytes]) -> None:
        path, starts = self._path(topic, partition), self._index(topic, partition)
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("ab") as file:
            file.truncate(starts[-1])  # half a line that a cut left behind was never acknowledged
            file.write(b"".join(lines))
            file.flush()
            os.fsync(file.fileno())
        for line in lines:
            starts.append(starts[-1] + len(line))

    def _index(self, topic: str, partition: int) -> list[int]:
        starts = self._starts.get((topic, partition))
        if starts is None:
            starts, path = [0], self._path(topic, partition)
            if path.is_file():
                with path.open("rb") as file:
                    for line in file:
                        if line.endswith(b"\n"):
                            starts.append(starts[-1] + len(line))
            self._starts[topic, partition] = starts
        return starts

    def _messages(self, topic: str, partition: int, offset: int, limit: int) -> Iterator[Message]:
        starts = self._index(topic, partition)
        last = min(offset + limit, len(starts) - 1)
        if offset >= last:
            return
        with self._path(topic, partition).open("rb") as file:
            file.seek(starts[offset])
            for number in range(offset, last):
                kafka_time, key, payload, headers = json.loads(file.readline())
                values = {name: bytes.fromhex(value) for name, value in headers.items()}
                yield Message(Position(topic, partition, number), kafka_time, bytes.fromhex(key), bytes.fromhex(payload), values)
