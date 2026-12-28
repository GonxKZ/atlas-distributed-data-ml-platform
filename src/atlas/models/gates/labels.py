"""Only labels that are closed, and closed before the next block of days begins."""

from __future__ import annotations

import numpy as np

from atlas.core.clock import DAY
from atlas.core.models import LABEL_CLOSES_AFTER, GateResult
from atlas.models.evaluation import Trial


class Labels:
    name = "labels"

    def check(self, trial: Trial) -> GateResult:
        asked, closed, split = trial.data.requests.requested_at, trial.data.closed_at, trial.candidate.split
        wrong = (closed > trial.runtime.clock.now()) | (closed < asked + LABEL_CLOSES_AFTER)
        for block, following in ((split.training, split.validation), (split.validation, split.test)):
            wrong |= (asked >= block.start) & (asked < block.end) & (closed > following.start)
        count, days = int(np.count_nonzero(wrong)), LABEL_CLOSES_AFTER // DAY
        detail = f"{count} of {len(asked)} labels were not closed after {days} days and before the next block"
        return GateResult(gate=self.name, passed=count == 0, observed=count, limit=0, detail=detail)


GATE = Labels()
