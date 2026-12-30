"""What a module may ask of another one. Each port has two implementations: light, in one process, and full."""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol, runtime_checkable

import pyarrow as pa

from atlas.core.clock import Micros
from atlas.core.events import Message
from atlas.core.features import Entity, FeatureService, FeatureView, Joined, PublishedState
from atlas.core.settings import Paths
from atlas.core.tables import Policy, TableSpec


@dataclass(frozen=True, slots=True)
class Snapshot:
    id: int
    committed_at: Micros
    operation: str
    summary: Mapping[str, str]


@dataclass(frozen=True, slots=True)
class Numbered:
    """A source that numbers its batches and loads them in order. The last number is a property of the table."""

    source: str
    number: int


@dataclass(frozen=True, slots=True)
class ByContent:
    """A loose file. Every row carries this digest in ``_batch_id``."""

    digest: str


@dataclass(frozen=True, slots=True)
class RefMove:
    table: str
    ref: str
    kind: str
    """``branch`` or ``tag``."""
    expected: int | None
    """Snapshot the reference must still point to. None if it must not exist yet."""
    target: int


class Lake(Protocol):
    """Iceberg tables. Names are ``namespace.table``; an instant is a snapshot id or the name of a tag or branch."""

    def ensure(self, spec: TableSpec) -> None:
        """Create the table with its partition, its properties and an empty first snapshot, or add its new columns."""
        ...

    def names(self) -> tuple[str, ...]:
        """Every table of the catalog, in order."""
        ...

    def policy(self, name: str) -> Policy | None:
        """Who writes the table and how long it keeps things, read from its properties. None if it is not one of ours."""
        ...

    def head(self, name: str, ref: str = "main") -> int | None: ...

    def history(self, name: str) -> tuple[Snapshot, ...]:
        """Ancestors of main, newest first."""
        ...

    def read(self, name: str, *, at: int | str | None = None, columns: Sequence[str] | None = None, where: str | None = None) -> pa.Table: ...

    def added(self, name: str, since: int | None, until: int) -> pa.Table:
        """Rows appended after ``since`` up to ``until``. The whole table if ``since`` has expired or is None."""
        ...

    def append(self, name: str, rows: pa.Table, *, note: Mapping[str, str] | None = None) -> int:
        """Append and return the new snapshot. Only for a single writer that can tell whether a lost answer had entered.

        ``note`` goes to the summary of the snapshot, where ``history`` gives it back. The light stream signs its
        commits there with the same two keys as Flink, so the same check finds a checkpoint that entered twice.
        """
        ...

    def append_once(self, name: str, rows: pa.Table, batch: Numbered | ByContent) -> bool:
        """Append unless the batch is already there. False if it was. Safe with two copies of the same step."""
        ...

    def append_new(self, name: str, rows: pa.Table, key: Sequence[str]) -> int:
        """Append the rows whose key is not in the table yet, and return how many. Safe with two copies of the same step.

        For slices that can come back different: the version of a row that was there before stays, and with it what
        could be known at the time. The key includes the column that changes with every correction.
        """
        ...

    def replace(self, name: str, rows: pa.Table, *, where: str | None = None) -> int:
        """Leave in the table exactly ``rows``, in one commit. With ``where``, only the rows that match it are replaced."""
        ...

    def tag(self, name: str, tag: str, snapshot_id: int, keep_days: int | None = None) -> None: ...

    def drop_ref(self, name: str, ref: str) -> None:
        """Remove a tag or a branch if it is there. Its files go with the next maintenance."""
        ...

    def move_refs(self, moves: Sequence[RefMove]) -> None:
        """All of them move or none does. Raises ``ConflictError`` if any expected snapshot is no longer the current one."""
        ...


class OnlineStore(Protocol):
    def read(self, view: FeatureView, keys: Sequence[int]) -> Mapping[int, PublishedState | None]: ...

    def write(self, view: FeatureView, rows: Sequence[PublishedState]) -> None:
        """Only the publisher calls it."""
        ...

    def join(self, service: FeatureService, keys: Mapping[Entity, int]) -> Joined:
        """Everything a request needs, in one call. Safe from several threads at once."""
        ...

    def close(self) -> None: ...


class EventLog(Protocol):
    """Kafka in the full profile; an append-only file with the same positions in the light one."""

    def send(self, topic: str, partition: int, key: bytes, payload: bytes, headers: Mapping[str, bytes]) -> None:
        """Queue a message. Blocks when the queue is full, which is how a slow broker slows the source down."""
        ...

    def flush(self, timeout_s: float) -> None:
        """Wait for every acknowledgement. Raises ``NotDeliveredError`` if any message was not stored."""
        ...

    def read(self, topic: str, since: Mapping[int, int], limit: int) -> Sequence[Message]:
        """Next messages of each partition, from the given offsets."""
        ...

    def close(self) -> None:
        """Send what is queued and let go of the connection."""
        ...


@dataclass(frozen=True, slots=True)
class Piece:
    """A closed slice of a source: a file, a page or an interval."""

    identity: str
    mark: str
    """Where the source stands once this piece is stored."""


class Repeats(StrEnum):
    SAME = "same"
    """Reading the piece again gives the same rows, as with a file: ``append_once``."""
    MAY_CHANGE = "may_change"
    """It can come back different, as a query does: ``append_new``, with the key of its contract."""


@runtime_checkable
class Connector(Protocol):
    """A batch source. A new one is a new file in ``atlas.sources.connectors`` and its contract.

    Addresses and passwords come from the settings of ``sources``. Without them, everything is looked for in
    ``paths.feed``, which is where the simulated company leaves its files and the address of its weather API.
    """

    name: str
    version: str
    contract: str
    repeats: Repeats

    def pieces(self, paths: Paths, mark: str | None, now: Micros) -> Iterator[Piece]:
        """Closed slices since ``mark``, oldest first, with the overlap that the contract of the source asks for."""
        ...

    def read(self, paths: Paths, piece: Piece) -> Iterator[Mapping[str, object]]:
        """Rows as the source gives them. The runner checks them against the contract and types them."""
        ...


class Lease(Protocol):
    def check(self) -> None:
        """Raise ``LeaseLostError`` if the lock is gone. Call it before every write that two owners would break."""
        ...


class Locks(Protocol):
    def hold(self, name: str, *, wait: bool) -> AbstractContextManager[Lease]:
        """One owner per name in the whole platform. With ``wait=False`` raises ``LockedError`` if it is taken."""
        ...
