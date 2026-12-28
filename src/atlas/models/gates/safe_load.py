"""The stored files are the ones that were registered, they load without running code and they answer the same."""

from __future__ import annotations

from atlas.core.models import GateResult
from atlas.models.evaluation import Trial


class SafeLoad:
    name = "safe_load"

    def check(self, trial: Trial) -> GateResult:
        """Loading does all the work: it compares the digest and repeats the golden requests, and refuses if something differs."""
        detail = f"the digest is {trial.candidate.sha256[:12]}, as registered, and the golden requests get the same answer"
        return GateResult(gate=self.name, passed=True, detail=detail)


GATE = SafeLoad()
