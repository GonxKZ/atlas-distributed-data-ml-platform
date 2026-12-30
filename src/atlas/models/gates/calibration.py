"""The decision multiplies the probability by a price, so the probability has to be right and not only well ordered."""

from __future__ import annotations

from typing import Final

import numpy as np

from atlas.core.models import GateResult
from atlas.models import metrics
from atlas.models.evaluation import Trial

_BAND: Final = 0.10


class Calibration:
    name = "calibration"

    def check(self, trial: Trial) -> GateResult:
        late, weight, day, draws = trial.test.late, trial.test.weight, trial.day, trial.draws
        announced = (draws @ metrics.by_day(weight * trial.scores, day)) / (draws @ metrics.by_day(weight * late, day)) - 1
        low, high = np.nanquantile(announced, (0.025, 0.975))
        near = bool(low <= _BAND and high >= -_BAND)
        gap = metrics.calibration_gap(late, trial.scores, weight)
        detail = f"it announces {gap:+.1%} late parcels, from {low:+.1%} to {high:+.1%}"
        if trial.reference is None:
            return GateResult(gate=self.name, passed=near, observed=gap, limit=_BAND, detail=detail)
        error = weight * ((trial.scores - late) ** 2 - (trial.reference - late) ** 2)
        least = float(np.quantile((draws @ metrics.by_day(error, day)) / (draws @ metrics.by_day(weight, day)), 0.025))
        detail += f"; the Brier score changes {least:+.4f} at best against version {trial.champion}"
        return GateResult(gate=self.name, passed=near and least <= 0, observed=gap, limit=_BAND, detail=detail)


GATE = Calibration()
