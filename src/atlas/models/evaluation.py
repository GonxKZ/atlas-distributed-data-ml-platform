"""Puts a candidate before every gate. All of them look at the same rows: the test days, that no recipe has seen."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from functools import cache, cached_property
from typing import Any, Protocol, runtime_checkable

from numpy.typing import NDArray

from atlas.core.clock import DAY
from atlas.core.errors import RefusedError
from atlas.core.features import Floats, TrainingSet
from atlas.core.models import GateReport, GateResult
from atlas.core.plugins import discover
from atlas.features.matrix import build_matrix
from atlas.models import metrics
from atlas.models.training import check_both, within
from atlas.modules import LoadedModel
from atlas.runtime import Runtime

SEED = 0
"""Of the draws of days. It is fixed so that the same evidence always gets the same verdict."""


@dataclass(frozen=True)
class Trial:
    """What a gate can look at. If something cannot be had, it raises ``RefusedError`` and the gate does not pass."""

    runtime: Runtime
    version: int
    recipe: str
    data: TrainingSet
    truth: Floats | None
    """The real probability of each row. Only synthetic data has it."""
    champion: int | None
    load: Callable[[int], LoadedModel]

    @cached_property
    def candidate(self) -> LoadedModel:
        return self.load(self.version)

    @cached_property
    def test(self) -> TrainingSet:
        rows = within(self.data, self.candidate.split.test)
        check_both("test", rows.late)
        return rows

    @cached_property
    def day(self) -> NDArray[Any]:
        """Number of the day of each row of the test."""
        return self.test.requests.requested_at // DAY

    @cached_property
    def scores(self) -> Floats:
        return self._scores(self.candidate)

    @cached_property
    def reference(self) -> Floats | None:
        """What the model in service says of the same rows."""
        return None if self.champion is None else self._scores(self.load(self.champion))

    @cached_property
    def draws(self) -> Floats:
        return metrics.draws(len(set(self.day.tolist())), SEED)

    def _scores(self, loaded: LoadedModel) -> Floats:
        return loaded.model.predict(build_matrix(self.test.requests, self.test.joined, loaded.service))


@runtime_checkable
class Gate(Protocol):
    """One reason to stop a candidate. A new one is a new file in ``atlas.models.gates``."""

    name: str

    def check(self, trial: Trial) -> GateResult: ...


def gates() -> Mapping[str, Gate]:
    return discover("atlas.models.gates", Gate)


def judge(runtime: Runtime, version: int, sha256: str, recipe: str, data: TrainingSet, truth: Floats | None, champion: int | None, load: Any) -> GateReport:
    trial = Trial(runtime, version, recipe, data, truth, champion, cache(load))
    results = [_result(gate, trial) for _, gate in sorted(gates().items())]
    return GateReport(version=version, sha256=sha256, compared_with=champion, results=tuple(results))


def _result(gate: Gate, trial: Trial) -> GateResult:
    try:
        return gate.check(trial)
    except RefusedError as error:
        return GateResult(gate=gate.name, passed=False, detail=str(error))
