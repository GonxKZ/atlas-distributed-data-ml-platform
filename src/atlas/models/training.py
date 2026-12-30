"""Fits a recipe and leaves its folder where the registry can take it from."""

from __future__ import annotations

import subprocess
from pathlib import Path
from uuid import uuid4

import numpy as np

from atlas.core.errors import RefusedError
from atlas.core.features import FeatureService, Floats, TrainingSet
from atlas.core.lineage import table
from atlas.core.models import Candidate, LabeledRows, Period, Recipe, Split
from atlas.core.settings import ROOT
from atlas.features.matrix import build_matrix
from atlas.models import artifact, metrics
from atlas.models.artifact import Golden, Manifest
from atlas.models.settings import ModelSettings
from atlas.runtime import Runtime, step


def within(data: TrainingSet, period: Period) -> TrainingSet:
    return data.select((data.requests.requested_at >= period.start) & (data.requests.requested_at < period.end))


def rows_of(data: TrainingSet, service: FeatureService, period: Period) -> LabeledRows:
    rows = within(data, period)
    return LabeledRows(service.columns, build_matrix(rows.requests, rows.joined, service), rows.late, rows.weight)


def check_both(name: str, late: Floats) -> None:
    """Without some of each, there is nothing to learn from those days and no way to judge with them."""
    if len(np.unique(late)) < 2:
        raise RefusedError(f"the {name} days have {len(late)} parcels, and a model needs some late and some on time")


def train(runtime: Runtime, recipe: Recipe, service: FeatureService, data: TrainingSet, split: Split, seed: int) -> Candidate:
    inputs = [table(name, snapshot) for name, snapshot in data.snapshots.items()]
    with step(runtime, "models.train", partition=recipe.name, inputs=inputs) as current:
        training, validation = rows_of(data, service, split.training), rows_of(data, service, split.validation)
        check_both("training", training.late)
        check_both("validation", validation.late)
        model = recipe.fit(training, validation, seed)
        judged = validation.late, model.predict(validation.matrix), validation.weight
        found = {name: float(getattr(metrics, name)(*judged)) for name in ("auc", "log_loss", "brier", "calibration_gap")}
        held = within(data, split.validation)
        chosen = np.zeros(len(held), dtype=np.bool_)
        chosen[np.linspace(0, len(held) - 1, min(artifact.GOLDEN, len(held))).astype(np.int64)] = True
        manifest = Manifest(
            recipe=recipe.name,
            service=service.name,
            columns=service.columns,
            split={name: (block.start, block.end) for name, block in zip(Split.__slots__, (split.training, split.validation, split.test), strict=True)},
            data_digest=data.digest(),
            training_snapshots=dict(sorted(data.snapshots.items())),
            seed=seed,
            git_commit=commit(),
            metrics=found,
        )
        draft = runtime.paths.work / "candidates" / f"draft-{uuid4().hex}"
        draft.mkdir(parents=True)
        artifact.write(draft, recipe, model, manifest, Golden.of(held.select(chosen), service, model))
        sha256 = artifact.digest(draft)
        current.rows, current.detail = len(training.late), {"sha256": sha256, **found}
        folder = _named(draft, sha256)
        return Candidate(recipe.name, service.name, folder, sha256, split, manifest.data_digest, data.snapshots, manifest.git_commit, seed, found)


def _named(draft: Path, sha256: str) -> Path:
    """The folder takes the name of its content, so training the same thing twice leaves one folder."""
    folder = draft.with_name(sha256[:16])
    if folder.exists():
        for path in draft.iterdir():
            path.unlink()
        draft.rmdir()
    else:
        draft.rename(folder)
    return folder


def commit() -> str:
    """Commit of the code that is running, with ``-dirty`` if it has changes that are not in it."""
    given = ModelSettings().git_commit
    if given:
        return given
    order = ["git", "-C", str(ROOT), "describe", "--always", "--dirty", "--abbrev=40", "--exclude=*"]
    try:
        done = subprocess.run(order, capture_output=True, text=True, check=False)
    except FileNotFoundError:
        return "unknown"
    return done.stdout.strip() if done.returncode == 0 else "unknown"
