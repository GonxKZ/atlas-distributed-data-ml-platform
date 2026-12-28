"""Nothing that a model learned from may have been unreadable at the time. It is the only gate that sees that mistake."""

from __future__ import annotations

from typing import Final

import numpy as np
import pyarrow as pa

from atlas.core.errors import RefusedError
from atlas.core.features import MISSING, FeatureView, Floats, Instants, JoinedView
from atlas.core.models import GateResult
from atlas.features.api import views
from atlas.models.evaluation import SEED, Trial

_SAMPLE: Final = 1000


class Time:
    name = "time"

    def check(self, trial: Trial) -> GateResult:
        asked = trial.data.requests.requested_at
        known = {name: view for name, view in views().items() if name in trial.data.joined}
        ahead = {name: int((trial.data.joined[name].available_at > asked).sum()) for name in known}
        if any(ahead.values()):
            said = ", ".join(f"{count} of {len(asked)} in {name}" for name, count in ahead.items() if count)
            return GateResult(gate=self.name, passed=False, observed=sum(ahead.values()), limit=0, detail=f"values that nobody could read yet: {said}")
        rows = np.sort(np.random.default_rng(SEED).choice(len(asked), min(_SAMPLE, len(asked)), replace=False))
        different = sum(self._different(trial, view, rows) for view in known.values())
        detail = f"{len(rows)} rows of {len(asked)} compared with the definition, one by one: {different} are different"
        return GateResult(gate=self.name, passed=different == 0, observed=different, limit=0, detail=detail)

    def _different(self, trial: Trial, view: FeatureView, rows: Instants) -> int:
        """How many rows do not have the state that the definition gives."""
        table = f"gold.{view.name}_states"
        if table not in trial.data.snapshots:
            raise RefusedError(f"the data does not say from which version of {table} it comes")
        states = trial.runtime.lake.read(table, at=trial.data.snapshots[table])
        columns = {name: states[name].to_numpy() for name in ("key", "revision", *view.features)}
        happened, readable = (states[name].cast(pa.int64()).to_numpy() for name in ("event_at", "available_at"))
        joined, keys, asked = trial.data.joined[view.name], trial.data.keys[view.entity], trial.data.requests.requested_at
        different = 0
        for row in rows:
            visible = np.flatnonzero((columns["key"] == keys[row]) & (readable <= asked[row]))
            if len(visible) == 0:
                different += joined.available_at[row] != MISSING
                continue
            newest = visible[np.lexsort((columns["revision"][visible], happened[visible]))[-1]]
            values = np.array([columns[name][newest] for name in view.features], dtype=np.float64)
            different += not _same(joined, int(row), int(happened[newest]), int(readable[newest]), values)
        return int(different)


def _same(joined: JoinedView, row: int, event_at: int, available_at: int, values: Floats) -> bool:
    return bool(joined.event_at[row] == event_at and joined.available_at[row] == available_at and np.array_equal(joined.values[row], values, equal_nan=True))


GATE = Time()
