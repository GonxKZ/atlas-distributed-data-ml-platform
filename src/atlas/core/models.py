"""What a model goes through before it answers, and the record of who let it pass."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Final, Protocol, runtime_checkable

from pydantic import AwareDatetime, BaseModel, ConfigDict

from atlas.core.clock import DAY, Micros
from atlas.core.features import Floats

MODEL: Final = "late_delivery"
"""Name of the only model of the platform, in MLflow and in every table."""

LABEL_CLOSES_AFTER: Final = 3 * DAY
"""A label is only used this long after its request, known or not: the results that arrive first are the good ones."""


@dataclass(frozen=True, slots=True)
class Period:
    """Requests made from ``start`` up to, but not including, ``end``."""

    start: Micros
    end: Micros

    def __post_init__(self) -> None:
        if self.end <= self.start:
            raise ValueError("a period must end after it starts")


@dataclass(frozen=True, slots=True)
class Split:
    """Training, validation and test, always in the order of time."""

    training: Period
    validation: Period
    test: Period

    def __post_init__(self) -> None:
        for earlier, later in ((self.training, self.validation), (self.validation, self.test)):
            if later.start < earlier.end + LABEL_CLOSES_AFTER:
                raise ValueError("a block starts before the labels of the previous one are closed")


class Model(Protocol):
    def predict(self, matrix: Floats) -> Floats:
        """Probability that each parcel arrives late."""
        ...


@dataclass(frozen=True, slots=True)
class LabeledRows:
    """Requests of one period with a closed label, ready for a recipe or for a metric."""

    columns: tuple[str, ...]
    """Names of the columns of the matrix. A recipe finds by name the ones it treats apart, such as the parcel type."""
    matrix: Floats
    late: Floats
    weight: Floats
    """How many parcels each row stands for. See ``atlas.core.predictions.outcome_weight``."""


@runtime_checkable
class Recipe(Protocol):
    """How a kind of model is trained, saved and loaded. A new kind is a new file in ``atlas.models.recipes``.

    ``fit`` chooses its own settings by looking at ``validation``. It never receives the test period.
    ``save`` writes text or numbers, never a serialized Python object: loading a model must not run code.
    """

    name: str

    def fit(self, training: LabeledRows, validation: LabeledRows, seed: int) -> Model: ...
    def save(self, model: Model, folder: Path) -> None: ...
    def load(self, folder: Path) -> Model: ...


@dataclass(frozen=True, slots=True)
class Candidate:
    """A trained model on disk, with everything needed to repeat it."""

    recipe: str
    service: str
    folder: Path
    sha256: str
    """Digest of the sorted digests of every file in the folder."""
    split: Split
    data_digest: str
    """``TrainingSet.digest`` of the rows that it was trained with."""
    training_snapshots: Mapping[str, int]
    git_commit: str
    seed: int
    metrics: Mapping[str, float]
    """Measured on the validation days, never on the test ones. The best of these goes to the gates."""


class GateResult(BaseModel):
    model_config = ConfigDict(frozen=True)

    gate: str
    passed: bool
    observed: float | None = None
    limit: float | None = None
    detail: str


class GateReport(BaseModel):
    model_config = ConfigDict(frozen=True)

    version: int
    sha256: str
    compared_with: int | None
    """Version that was serving when the gates ran. None for the first model."""
    results: tuple[GateResult, ...]

    @property
    def passed(self) -> bool:
        return bool(self.results) and all(result.passed for result in self.results)


class ModelEventKind(StrEnum):
    REGISTERED = "registered"
    SHADOWED = "shadowed"
    """It scores real requests and nobody sees its answers."""
    VALIDATED = "validated"
    REJECTED = "rejected"
    APPROVED = "approved"
    PROMOTED = "promoted"
    ROLLED_BACK = "rolled_back"
    RETIRED = "retired"


class ModelEvent(BaseModel):
    """One line of ``control.model_events``. The table only grows; the alias in MLflow is a consequence of it."""

    model_config = ConfigDict(frozen=True)

    model: str
    version: int
    sha256: str
    recipe: str
    event: ModelEventKind
    previous_version: int | None = None
    actor: str
    reason: str
    gate_report: GateReport | None = None
    training_snapshots: Mapping[str, int] | None = None
    feature_service: str | None = None
    git_commit: str | None = None
    at: AwareDatetime
