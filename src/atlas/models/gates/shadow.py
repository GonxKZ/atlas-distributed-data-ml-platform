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
        columns = ["prediction_id", "requested_at", "model_version", "shadow_of"]
        rows = trial.runtime.lake.read("gold.predictions", columns=columns, where=f"requested_at >= '{started.at.isoformat()}'").to_pylist()
        scored = {row["shadow_of"] for row in rows if row["model_version"] == trial.version}
        answered = sorted((row["requested_at"], row["prediction_id"]) for row in rows if row["shadow_of"] is None and row["model_version"] is not None)
        followed = [name in scored for _, name in answered]
        # The service takes some seconds to find out. Whatever it answered before is no fault of the candidate, whose day starts after it.
        before = followed.index(True) if any(followed) else 0
        since = answered[before - 1][0] if before else started.at
        needed, hours = ModelSettings().shadow_hours, (trial.runtime.clock.now() - from_datetime(since)) / HOUR
        detail = f"it scored {sum(followed)} of {len(followed) - before} requests in {hours:g} hours, and it needs all of them for {needed:g}"
        passed = hours >= needed and any(followed) and all(followed[before:])
        return GateResult(gate=self.name, passed=passed, observed=hours, limit=needed, detail=detail)


GATE = Shadow()
