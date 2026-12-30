"""Features with two clocks: when something happened and when it could first be read.

A row of the log holds from its ``available_at`` until the next row of the same key. What is online is the last
row of the log, so training and serving read the same thing by construction.
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from itertools import compress
from typing import Final

import numpy as np
from numpy.typing import NDArray

from atlas.core.clock import Micros


class Entity(StrEnum):
    """Who a feature describes. The value is the column that carries its key."""

    HUB = "hub_id"
    COURIER = "courier_id"
    ZONE = "zone_id"


class Reads(StrEnum):
    APPENDS = "appends"
    """Rows added since the last run. For tables that the stream job appends to."""
    PUBLISHED = "published"
    """The snapshot tagged ``published``. For tables that dbt replaces, so that nothing untested goes online."""


@dataclass(frozen=True, slots=True)
class FeatureView:
    name: str
    """The version is part of the name: ``hub_activity_v1``. A change of logic is a new view with its own log."""
    entity: Entity
    features: tuple[str, ...]
    ttl: Micros
    source: str
    reads: Reads
    event_at: str
    revision: str | None = None
    """Column that says which of two rows with the same ``event_at`` holds. Without it, the revision is 0."""

    @property
    def log(self) -> str:
        return f"gold.{self.name}_log"

    def column(self, feature: str) -> str:
        """Name of a feature in a training set and in the prediction log."""
        return f"{self.name}__{feature}"


@dataclass(frozen=True, slots=True)
class State:
    """Values of one key as they arrive, before anybody could read them."""

    key: int
    event_at: Micros
    revision: int
    values: tuple[float | None, ...]


@dataclass(frozen=True, slots=True)
class PublishedState(State):
    available_at: Micros


def supersedes(new: State, current: State | None) -> bool:
    """Whether ``new`` must replace what is online.

    The pair (event_at, revision) decides. The revision travels online even when the values do not change:
    after a crash the stream job can emit a window with only part of its events, and it must lose against the
    complete one. An equal pair with other values is a recalculation, for example of a nightly rate.
    """
    if current is None:
        return True
    ahead, behind = (new.event_at, new.revision), (current.event_at, current.revision)
    return ahead > behind or (ahead == behind and new.values != current.values)


@dataclass(frozen=True, slots=True)
class FeatureService:
    """What a model asks for, with a name and a version. The order of the columns is the order of the matrix."""

    name: str
    request: tuple[str, ...]
    """Features computed from the request alone, such as the local hour."""
    views: tuple[FeatureView, ...]

    @property
    def columns(self) -> tuple[str, ...]:
        return self.request + tuple(view.column(feature) for view in self.views for feature in view.features)


type Floats = NDArray[np.float64]
type Instants = NDArray[np.int64]

MISSING: Final[Micros] = np.iinfo(np.int64).min
"""Instant of a row that does not exist. NumPy has no missing integers and a float would hide the mistake."""


@dataclass(frozen=True, slots=True)
class JoinedView:
    """One view joined to a block of requests, row by row, before any transformation."""

    event_at: Instants
    available_at: Instants
    values: Floats
    """One row per request and one column per feature; NaN where there is no value."""


@dataclass(frozen=True, slots=True)
class RequestBlock:
    """What the caller knows about each parcel. Training sends blocks; serving, one row."""

    requested_at: Instants
    promised_at: Instants
    distance_km: Floats
    parcel_type: Sequence[str]


type Joined = Mapping[str, JoinedView]
"""Joined views by name."""


@dataclass(frozen=True, slots=True)
class TrainingSet:
    """Past requests with the values that could be read then, and what happened to each parcel.

    It carries every joined view and not only those of one service, so two models that ask for different features can
    be compared on the same rows.
    """

    request_id: Sequence[str]
    parcel_id: Sequence[str]
    requests: RequestBlock
    keys: Mapping[Entity, Instants]
    joined: Joined
    late: Floats
    """1 if the parcel arrived after its promise or had no result when its label was closed; 0 if not."""
    weight: Floats
    """How many parcels each row stands for. Reassigned parcels are not here: nobody saw what would have happened."""
    closed_at: Instants
    """When the label was closed. No row may train a model whose next block starts before this instant."""
    snapshots: Mapping[str, int]
    """Snapshots of ``gold.training_set``, ``gold.labels`` and the states of every view that were published together."""

    def __len__(self) -> int:
        return len(self.request_id)

    def select(self, rows: NDArray[np.bool_]) -> TrainingSet:
        """The rows where the mask is true, in the same order."""
        requests = RequestBlock(
            self.requests.requested_at[rows], self.requests.promised_at[rows], self.requests.distance_km[rows], list(compress(self.requests.parcel_type, rows))
        )
        return TrainingSet(
            list(compress(self.request_id, rows)),
            list(compress(self.parcel_id, rows)),
            requests,
            {entity: keys[rows] for entity, keys in self.keys.items()},
            {name: JoinedView(view.event_at[rows], view.available_at[rows], view.values[rows]) for name, view in self.joined.items()},
            self.late[rows],
            self.weight[rows],
            self.closed_at[rows],
            self.snapshots,
        )

    def digest(self) -> str:
        """Identity of the rows. A candidate keeps the one it was trained with, and the gates refuse any other set."""
        parts: list[bytes] = ["\n".join(self.request_id).encode(), "\n".join(self.requests.parcel_type).encode()]
        arrays = [self.requests.requested_at, self.requests.promised_at, self.requests.distance_km, self.late, self.weight, self.closed_at]
        arrays += [self.keys[entity] for entity in sorted(self.keys)]
        for name in sorted(self.joined):
            view = self.joined[name]
            parts.append(name.encode())
            arrays += [view.event_at, view.available_at, view.values]
        whole = hashlib.sha256()
        for part in (*parts, *(np.ascontiguousarray(array).tobytes() for array in arrays)):
            whole.update(len(part).to_bytes(8, "big"))
            whole.update(part)
        return whole.hexdigest()
