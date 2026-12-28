"""The online store of the light profile: Feast on SQLite, one call at a time.

Feast keeps one SQLite connection per store and mixes the answers of two threads that ask at once, so every call holds a
lock. It never expires a value here: that is the work of ``build_matrix``, which looks at the time of the request.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import timedelta
from pathlib import Path
from threading import Lock
from typing import Any, Final

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from feast import Entity as FeastEntity
from feast import FeatureStore, Field, FileSource, RepoConfig, ValueType
from feast import FeatureView as FeastView
from feast.types import Float64, Int64

from atlas.core.clock import to_datetime
from atlas.core.features import MISSING, Entity, FeatureService, FeatureView, Joined, JoinedView, PublishedState

_STAMPS: Final = ("event_at", "available_at", "revision")
_WHEN: Final = "written_for"
"""Time column that Feast asks for. The instants of Atlas travel as integers, to the microsecond."""


class FeastStore:
    def __init__(self, folder: Path) -> None:
        folder.mkdir(parents=True, exist_ok=True)
        self._folder, self._lock = folder, Lock()
        config = RepoConfig(
            project="atlas",
            provider="local",
            registry=str(folder / "registry.db"),
            offline_store={"type": "duckdb"},
            online_store={"type": "sqlite", "path": str(folder / "online.db")},
            entity_key_serialization_version=3,
        )
        self._store = FeatureStore(config=config)
        self._registered = {view.name for view in self._store.list_feature_views()}

    def read(self, view: FeatureView, keys: Sequence[int]) -> Mapping[int, PublishedState | None]:
        if not keys:
            return {}
        columns = self._ask([view], [{view.entity.value: key} for key in keys])
        states: dict[int, PublishedState | None] = {}
        for row, key in enumerate(keys):
            event_at, available_at, revision = (columns[view.column(name)][row] for name in _STAMPS)
            values = tuple(columns[view.column(name)][row] for name in view.features)
            states[key] = None if event_at is None else PublishedState(key, event_at, revision, values, available_at)
        return states

    def write(self, view: FeatureView, rows: Sequence[PublishedState]) -> None:
        if not rows:
            return
        table = {
            view.entity.value: [state.key for state in rows],
            _WHEN: [to_datetime(state.event_at) for state in rows],
            **{name: pd.array([getattr(state, name) for state in rows], dtype="Int64") for name in _STAMPS},
            **{name: [state.values[position] for state in rows] for position, name in enumerate(view.features)},
        }
        with self._lock:
            self._register(view)
            self._store.write_to_online_store(view.name, pd.DataFrame(table))

    def join(self, service: FeatureService, keys: Mapping[Entity, int]) -> Joined:
        columns = self._ask(service.views, [{view.entity.value: keys[view.entity] for view in service.views}])

        def instant(view: FeatureView, name: str) -> Any:
            value = columns[view.column(name)][0]
            return np.array([MISSING if value is None else value], dtype=np.int64)

        return {
            view.name: JoinedView(
                instant(view, "event_at"),
                instant(view, "available_at"),
                np.array([[columns[view.column(name)][0] for name in view.features]], dtype=np.float64),
            )
            for view in service.views
        }

    def close(self) -> None:
        """Nothing is left halfway: every write is one transaction of SQLite, and Feast lets go of the file with the process."""

    def _ask(self, views: Sequence[FeatureView], rows: list[dict[str, int]]) -> Mapping[str, list[Any]]:
        names = [f"{view.name}:{name}" for view in views for name in (*_STAMPS, *view.features)]
        with self._lock:
            for view in views:
                self._register(view)
            return self._store.get_online_features(names, rows, full_feature_names=True).to_dict()

    def _register(self, view: FeatureView) -> None:
        if view.name in self._registered:
            return
        key = view.entity.value
        integers, reals = [key, *_STAMPS], view.features
        source = self._folder / f"{view.name}.parquet"  # Feast reads its columns. Nobody trains from it, so it has no rows
        types = [(name, pa.int64()) for name in integers] + [(name, pa.float64()) for name in reals]
        pq.write_table(pa.schema([*types, (_WHEN, pa.timestamp("us", tz="UTC"))]).empty_table(), source)  # pyright: ignore[reportUnknownMemberType]
        self._store.apply(
            [
                entity := FeastEntity(name=key, join_keys=[key], value_type=ValueType.INT64),
                FeastView(
                    name=view.name,
                    entities=[entity],
                    ttl=timedelta(0),
                    schema=[*(Field(name=name, dtype=Int64) for name in _STAMPS), *(Field(name=name, dtype=Float64) for name in reals)],
                    source=FileSource(name=f"{view.name}_source", path=str(source), timestamp_field=_WHEN),
                ),
            ]
        )
        self._registered.add(view.name)
