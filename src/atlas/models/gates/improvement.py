"""The candidate orders the parcels better than the model in service, and it is not the luck of some days."""

from __future__ import annotations

import numpy as np

from atlas.core.models import GateResult
from atlas.models import metrics
from atlas.models.evaluation import Trial

REFERENCE = "courier_rate"
"""The recipe that every other one is compared with, and the only one that can enter when nothing is in service."""


class Improvement:
    name = "improvement"

    def check(self, trial: Trial) -> GateResult:
        if trial.reference is None:
            detail = f"nothing is in service, and only {REFERENCE} can be the first"
            return GateResult(gate=self.name, passed=trial.recipe == REFERENCE, detail=detail)
        late, weight = trial.test.late, trial.test.weight
        new, old = (metrics.day_pairs(late, scores, weight, trial.day) for scores in (trial.scores, trial.reference))
        low, high = np.nanquantile(metrics.resampled_auc(new, trial.draws) - metrics.resampled_auc(old, trial.draws), (0.025, 0.975))
        mine, its = metrics.auc(late, trial.scores, weight), metrics.auc(late, trial.reference, weight)
        detail = (
            f"AUC {mine:.4f} against {its:.4f} of version {trial.champion}, in {trial.draws.shape[1]} days: the difference goes from {low:+.4f} to {high:+.4f}"
        )
        return GateResult(gate=self.name, passed=bool(low > 0), observed=float(low), limit=0, detail=detail)


GATE = Improvement()
