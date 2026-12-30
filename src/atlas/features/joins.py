"""Puts next to each request the state of its key at an instant. One join for whoever compares, by one clock or by the other."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any, Final

import numpy as np
import pyarrow as pa

from atlas.core.features import MISSING, Floats, Instants, JoinedView
from atlas.core.sql import over
from atlas.core.windows import WindowPolicy

_LAST_STATE: Final = """
select known.*
from asked asof left join (
  select * from states qualify row_number() over (partition by key, moment order by revision desc, available_at desc) = 1
) as known on known.key = asked.key and known.moment <= asked.moment
order by asked.n
"""

_WHOLE_WINDOW: Final = """
select asked.upto as event_at, greatest(asked.upto, coalesce(max(epoch_us(scans.kafka_time)), 0)) as available_at,
       count(*) filter (scans.event_type = 'incident') as incidents, count(*) filter (scans.event_type = 'loaded') as loaded
from asked
left join scans on scans.hub_id = asked.key and epoch_us(scans.event_time) >= asked.upto - $size and epoch_us(scans.event_time) < asked.upto
group by asked.n, asked.upto
order by asked.n
"""
"""Its columns count the same readings as ``WindowOperator``."""


def last_state(states: pa.Table, keys: Instants, instants: Instants, features: Sequence[str], *, by: str) -> JoinedView:
    """For each request, the last row of its key whose instant ``by`` is not later. ``by`` is ``event_at`` or ``available_at``."""
    asked = pa.table({"n": np.arange(len(keys)), "key": keys, "moment": instants})
    with over(asked=asked, states=states.append_column("moment", states[by].cast(pa.int64()))) as sql:
        return _view(sql.execute(_LAST_STATE).to_arrow_table(), features)


def whole_window(scans: pa.Table, hubs: Instants, asked_at: Instants, features: Sequence[str]) -> JoinedView:
    """For each request, everything that happened in the last window of its hub, whenever it was uploaded.

    ``available_at`` is the instant in which its last reading could be read, which is what gives this join away.
    """
    policy = WindowPolicy()
    asked = pa.table({"n": np.arange(len(hubs)), "key": hubs, "upto": asked_at // policy.slide * policy.slide})
    with over(asked=asked, scans=scans) as sql:
        return _view(sql.execute(_WHOLE_WINDOW, {"size": policy.size}).to_arrow_table(), features)


def _view(rows: pa.Table, features: Sequence[str]) -> JoinedView:
    return JoinedView(instants(rows["event_at"]), instants(rows["available_at"]), np.column_stack([reals(rows[name]) for name in features]))


def instants(column: pa.ChunkedArray[Any]) -> Instants:
    return column.cast(pa.int64()).fill_null(MISSING).to_numpy()


def reals(column: pa.ChunkedArray[Any]) -> Floats:
    """Empty values become NaN."""
    return column.cast(pa.float64()).to_numpy()
