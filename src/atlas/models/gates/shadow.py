"""The candidate has scored real requests for a day, with nobody seeing its answers, and has not missed any."""

from __future__ import annotations

from atlas.core.clock import HOUR, from_datetime
from atlas.core.models import GateResult, ModelEventKind
from atlas.models.evaluation import Trial
from atlas.models.ledger import Ledger, last
from atlas.models.settings import ModelSettings


class Shadow:
    name = "shadow"

    def check(self, trial: Trial) -> GateResult:
        if trial.champion is None:
            return GateResult(gate=self.name, passed=True, detail="nothing is in service, so there is nothing to follow")
        started = last(Ledger(trial.runtime).events(), trial.version, {ModelEventKind.SHADOWED})
        if started is None:
            return GateResult(gate=self.name, passed=False, detail="it has never been in the shadow")
        needed, hours = ModelSettings().shadow_hours, (trial.runtime.clock.now() - from_datetime(started.at)) / HOUR
        columns = ["prediction_id", "model_version", "shadow_of"]
        rows = trial.runtime.lake.read("gold.predictions", columns=columns, where=f"requested_at >= '{started.at.isoformat()}'").to_pylist()
        answered = {row["prediction_id"] for row in rows if row["shadow_of"] is None and row["model_version"] is not None}
        followed = answered & {row["shadow_of"] for row in rows if row["model_version"] == trial.version}
        detail = f"it scored {len(followed)} of {len(answered)} requests in {hours:g} hours, and it needs all of them for {needed:g}"
        passed = hours >= needed and len(answered) > 0 and followed == answered
        return GateResult(gate=self.name, passed=passed, observed=hours, limit=needed, detail=detail)


GATE = Shadow()
