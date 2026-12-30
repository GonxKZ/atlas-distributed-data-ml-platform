"""The only place that turns joined values into what a model receives, for training and for serving."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Final

import numpy as np
import pandas as pd

from atlas.core.clock import HOUR
from atlas.core.features import MISSING, FeatureService, Floats, Joined, RequestBlock
from atlas.core.predictions import ParcelType

LOCAL_ZONE: Final = "Europe/Madrid"
PARCEL_TYPES: Final = tuple(kind.value for kind in ParcelType)
"""The position is the code of the category. An unknown type reaches the model as empty."""


def _local(block: RequestBlock) -> pd.DatetimeIndex:
    return pd.DatetimeIndex(pd.to_datetime(block.requested_at, unit="us", utc=True)).tz_convert(LOCAL_ZONE)


REQUEST_FEATURES: Final[Mapping[str, Callable[[RequestBlock], Floats]]] = {
    "distance_km": lambda block: block.distance_km,
    "local_hour": lambda block: _local(block).hour.to_numpy(np.float64),
    "weekday": lambda block: _local(block).dayofweek.to_numpy(np.float64),
    "hours_to_promise": lambda block: (block.promised_at - block.requested_at) / HOUR,
    "parcel_type": lambda block: np.array([PARCEL_TYPES.index(t) if t in PARCEL_TYPES else np.nan for t in block.parcel_type], dtype=np.float64),
}


def build_matrix(requests: RequestBlock, joined: Joined, service: FeatureService) -> Floats:
    """One row per request, with the columns of ``service.columns``.

    A value older than the ``ttl`` of its view becomes empty. The clock is the one of the request, not the one of
    the machine, so that a replay expires the same values as the day it was served.
    """
    blocks = [REQUEST_FEATURES[name](requests)[:, None] for name in service.request]
    for view in service.views:
        rows = joined[view.name]
        known = rows.event_at != MISSING
        age = requests.requested_at - np.where(known, rows.event_at, requests.requested_at)
        blocks.append(np.where((known & (age <= view.ttl))[:, None], rows.values, np.nan))
    return np.concatenate(blocks, axis=1)
