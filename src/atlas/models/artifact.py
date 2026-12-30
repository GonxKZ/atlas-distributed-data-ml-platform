"""The folder of a model: its file, how it was made and some requests with the answer that it has to give.

Reading it runs nothing that comes in it. The digest is compared before opening any file, so whoever changes a byte after the
registration gets no further.
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Final, Self

import numpy as np
from pydantic import BaseModel, ConfigDict, ValidationError

from atlas.core.errors import RefusedError
from atlas.core.features import FeatureService, Floats, JoinedView, RequestBlock, TrainingSet
from atlas.core.keys import file_digest
from atlas.core.models import Model, Period, Recipe, Split
from atlas.features.matrix import build_matrix

GOLDEN: Final = 200
"""How many requests go with the model, taken from the validation days."""
_TOLERANCE: Final = 1e-9
_MANIFEST: Final = "manifest.json"
_GOLDEN: Final = "golden.json"


class Manifest(BaseModel):
    """Everything needed to train the same model again."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    recipe: str
    service: str
    columns: tuple[str, ...]
    split: Mapping[str, tuple[int, int]]
    data_digest: str
    training_snapshots: Mapping[str, int]
    seed: int
    git_commit: str
    metrics: Mapping[str, float]


class _GoldenView(BaseModel):
    event_at: list[int]
    available_at: list[int]
    values: list[list[float | None]]


class Golden(BaseModel):
    """Requests as they were before ``build_matrix``, so that a change in it is noticed too."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    requested_at: list[int]
    promised_at: list[int]
    distance_km: list[float]
    parcel_type: list[str]
    joined: dict[str, _GoldenView]
    scores: list[float]

    @classmethod
    def of(cls, data: TrainingSet, service: FeatureService, model: Model) -> Self:
        block, joined = data.requests, {view.name: data.joined[view.name] for view in service.views}
        return cls(
            requested_at=block.requested_at.tolist(),
            promised_at=block.promised_at.tolist(),
            distance_km=block.distance_km.tolist(),
            parcel_type=list(block.parcel_type),
            joined={
                name: _GoldenView(event_at=view.event_at.tolist(), available_at=view.available_at.tolist(), values=_with_gaps(view.values))
                for name, view in joined.items()
            },
            scores=model.predict(build_matrix(block, joined, service)).tolist(),
        )

    def furthest(self, model: Model, service: FeatureService) -> float:
        """Largest difference between what the model answers now and what it answered when it was trained."""
        block = RequestBlock(np.array(self.requested_at), np.array(self.promised_at), np.array(self.distance_km), self.parcel_type)
        joined = {
            name: JoinedView(np.array(view.event_at), np.array(view.available_at), np.array(view.values, dtype=np.float64).reshape(len(view.values), -1))
            for name, view in self.joined.items()
        }
        return float(np.abs(model.predict(build_matrix(block, joined, service)) - np.array(self.scores)).max(initial=0.0))


@dataclass(frozen=True, slots=True)
class Stored:
    """A model that came back from its folder and still answers the same."""

    recipe: str
    service: FeatureService
    split: Split
    data_digest: str
    model: Model


def _with_gaps(values: Floats) -> list[list[float | None]]:
    """JSON has no way to write a NaN."""
    return [[None if np.isnan(value) else float(value) for value in row] for row in values]


def digest(folder: Path) -> str:
    """Identity of a folder: the names and the content of all its files."""
    lines = sorted(f"{path.relative_to(folder).as_posix()} {file_digest(path)}" for path in folder.rglob("*") if path.is_file())
    return hashlib.sha256("\n".join(lines).encode()).hexdigest()


def write(folder: Path, recipe: Recipe, model: Model, manifest: Manifest, golden: Golden) -> None:
    recipe.save(model, folder)
    (folder / _MANIFEST).write_text(manifest.model_dump_json(indent=1), encoding="utf-8")
    (folder / _GOLDEN).write_text(golden.model_dump_json(), encoding="utf-8")


def read(folder: Path, sha256: str, recipes: Mapping[str, Recipe], services: Mapping[str, FeatureService]) -> Stored:
    if digest(folder) != sha256:
        raise RefusedError(f"the digest of the model is not {sha256[:12]}, the one that was registered: somebody has changed its files")
    try:
        manifest = Manifest.model_validate_json((folder / _MANIFEST).read_bytes())
        golden = Golden.model_validate_json((folder / _GOLDEN).read_bytes())
    except (OSError, ValidationError) as error:
        raise RefusedError(f"the folder of the model cannot be read: {error}") from error
    recipe, service = recipes.get(manifest.recipe), services.get(manifest.service)
    if recipe is None or service is None:
        missing = f"recipe {manifest.recipe}" if recipe is None else f"service {manifest.service}"
        raise RefusedError(f"the model asks for the {missing}, which does not exist")
    if service.columns != manifest.columns:
        raise RefusedError(f"the service {service.name} no longer has the columns that the model was trained with")
    try:
        model = recipe.load(folder)
        furthest = golden.furthest(model, service)
    except Exception as error:  # each library fails in its own way before a file that is not a model
        raise RefusedError(f"the file of the model cannot be loaded: {error}") from error
    if not furthest <= _TOLERANCE:
        raise RefusedError(f"the model does not repeat its golden requests: one of them moves {furthest:.3g}")
    blocks = {name: Period(*bounds) for name, bounds in manifest.split.items()}
    return Stored(manifest.recipe, service, Split(blocks["training"], blocks["validation"], blocks["test"]), manifest.data_digest, model)
