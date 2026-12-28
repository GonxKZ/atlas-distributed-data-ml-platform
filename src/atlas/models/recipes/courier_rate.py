"""How often the courier has been late. It is the first version of every installation, and what the others have to beat."""

from __future__ import annotations

from pathlib import Path
from typing import Final, cast

import numpy as np
from pydantic import BaseModel, ConfigDict

from atlas.core.errors import ConfigurationError
from atlas.core.features import Floats
from atlas.core.models import LabeledRows, Model

_FILE: Final = "model.json"


class CourierRateModel(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=False)

    column: str
    position: int
    otherwise: float
    """For a courier without history: the rate of all the days it was trained with."""

    def predict(self, matrix: Floats) -> Floats:
        rate = matrix[:, self.position]
        return np.where(np.isnan(rate), self.otherwise, rate)


class CourierRate:
    name = "courier_rate"
    column = "courier_history_v1__late_rate_28d"

    def fit(self, training: LabeledRows, validation: LabeledRows, seed: int) -> CourierRateModel:
        if self.column not in training.columns:
            raise ConfigurationError(f"{self.name} needs the column {self.column}, and the service does not ask for it")
        base = float(np.average(training.late, weights=training.weight))
        return CourierRateModel(column=self.column, position=training.columns.index(self.column), otherwise=base)

    def save(self, model: Model, folder: Path) -> None:
        (folder / _FILE).write_text(cast("CourierRateModel", model).model_dump_json(indent=1), encoding="utf-8")

    def load(self, folder: Path) -> CourierRateModel:
        return CourierRateModel.model_validate_json((folder / _FILE).read_bytes())


RECIPE = CourierRate()
