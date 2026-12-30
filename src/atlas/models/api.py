"""What the module of models offers. See ``atlas.modules.Models``.

``prune`` does not exist yet, and says so.
"""

from __future__ import annotations

from collections.abc import Mapping

from atlas.core.errors import ConfigurationError, RefusedError
from atlas.core.features import FeatureService, Floats, TrainingSet
from atlas.core.lineage import model, table
from atlas.core.models import MODEL, Candidate, GateReport, ModelEventKind, Recipe, Split
from atlas.core.plugins import discover
from atlas.features.api import services
from atlas.models import evaluation, promotion, training
from atlas.models.artifact import Stored
from atlas.models.ledger import Ledger, last
from atlas.models.registry import Registry
from atlas.modules import LoadedModel
from atlas.runtime import Runtime, step


def recipes() -> Mapping[str, Recipe]:
    return discover("atlas.models.recipes", Recipe)


def train(runtime: Runtime, recipe: str, service: FeatureService, data: TrainingSet, split: Split, seed: int) -> Candidate:
    known = recipes()
    if recipe not in known:
        raise ConfigurationError(f"no recipe is called {recipe}: there are {', '.join(sorted(known))}")
    return training.train(runtime, known[recipe], service, data, split, seed)


def register(runtime: Runtime, candidate: Candidate, *, actor: str) -> int:
    inputs = [table(name, snapshot) for name, snapshot in candidate.training_snapshots.items()]
    with runtime.locks.hold(promotion.LOCK, wait=True), step(runtime, "models.register", inputs=inputs) as current:
        version = Registry(runtime).store(candidate)
        for name, snapshot in candidate.training_snapshots.items():  # without a tag, maintenance would remove what it was trained with
            runtime.lake.tag(name, f"training-{version}", snapshot)
        ledger = Ledger(runtime)
        if last(ledger.events(), version, {ModelEventKind.REGISTERED}) is None:
            ledger.register(version, candidate, actor)
        current.outputs.append(model(MODEL, version))
        return version


def start_shadow(runtime: Runtime, version: int, *, actor: str, reason: str) -> None:
    Ledger(runtime).add(version, ModelEventKind.SHADOWED, actor=actor, reason=reason)


def evaluate(runtime: Runtime, version: int, data: TrainingSet, *, actor: str, truth: Floats | None = None) -> GateReport:
    ledger = Ledger(runtime)
    registered = ledger.registered(version)
    inputs = [model(MODEL, version), *(table(name, snapshot) for name, snapshot in data.snapshots.items())]
    with step(runtime, "models.evaluate", partition=str(version), inputs=inputs) as current:
        try:
            trained_with = _open(runtime, version).data_digest
        except RefusedError:
            trained_with = None  # the gate of loading will say why
        if trained_with is not None and trained_with != data.digest():
            raise RefusedError(f"version {version} was trained with other data, and judging it with this one would say nothing")

        def opened(which: int) -> LoadedModel:
            return load(runtime, which)

        report = evaluation.judge(runtime, version, registered.sha256, registered.recipe, data, truth, ledger.champion(), opened)
        failed = [result.gate for result in report.results if not result.passed]
        verdict = ModelEventKind.VALIDATED if report.passed else ModelEventKind.REJECTED
        ledger.add(version, verdict, actor=actor, reason=f"it did not pass {', '.join(failed)}" if failed else "it passed every gate", gate_report=report)
        current.detail |= {result.gate: result.passed for result in report.results}
        return report


def approve(runtime: Runtime, version: int, *, actor: str, reason: str) -> None:
    promotion.approve(runtime, version, actor, reason)


def promote(runtime: Runtime, version: int, *, expect: int | None, actor: str, reason: str) -> None:
    promotion.promote(runtime, version, expect, actor, reason)


def rollback(runtime: Runtime, *, actor: str, reason: str, force: bool = False) -> int:
    return promotion.rollback(runtime, actor, reason, force)


def champion(runtime: Runtime) -> int | None:
    return Ledger(runtime).champion()


def shadow(runtime: Runtime) -> int | None:
    return Ledger(runtime).shadow()


def load(runtime: Runtime, version: int) -> LoadedModel:
    stored = _open(runtime, version)
    return LoadedModel(version, Ledger(runtime).registered(version).sha256, stored.service, stored.split, stored.model)


def sync(runtime: Runtime) -> bool:
    return promotion.sync(runtime)


def prune(runtime: Runtime) -> tuple[int, ...]:
    raise ConfigurationError("removing old versions is not available yet")


def _open(runtime: Runtime, version: int) -> Stored:
    return Registry(runtime).open(version, Ledger(runtime).registered(version).sha256, recipes(), services())
