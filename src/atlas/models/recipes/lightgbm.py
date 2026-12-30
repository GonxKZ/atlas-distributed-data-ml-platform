"""Trees that correct each other. They find by themselves the curves and the crossings that the regression cannot see."""

from __future__ import annotations

from importlib import import_module
from pathlib import Path
from typing import Any, Final, cast

import numpy as np

from atlas.core.features import Floats
from atlas.core.models import LabeledRows, Model

_FILE: Final = "model.txt"
_LEAVES: Final = (7, 15, 31)
_SMALLEST: Final = (100, 300)
_TREES: Final = 600
_PATIENCE: Final = 30
"""Trees without any improvement on the validation days before it stops."""


class LightGBMModel:
    """It is kept as the text of LightGBM, which holds splits and numbers and no code."""

    def __init__(self, text: str) -> None:
        lightgbm: Any = import_module("lightgbm")
        self.text = text
        self._booster = lightgbm.Booster(model_str=text)

    def predict(self, matrix: Floats) -> Floats:
        return np.asarray(self._booster.predict(matrix, num_threads=1), dtype=np.float64)


class LightGBM:
    name = "lightgbm"

    def fit(self, training: LabeledRows, validation: LabeledRows, seed: int) -> LightGBMModel:
        found = [_grown(training, validation, seed, leaves, smallest) for leaves in _LEAVES for smallest in _SMALLEST]
        return LightGBMModel(min(found, key=lambda item: item[0])[1])

    def save(self, model: Model, folder: Path) -> None:
        (folder / _FILE).write_text(cast("LightGBMModel", model).text, encoding="utf-8")

    def load(self, folder: Path) -> LightGBMModel:
        return LightGBMModel((folder / _FILE).read_text(encoding="utf-8"))


def _grown(training: LabeledRows, validation: LabeledRows, seed: int, leaves: int, smallest: int) -> tuple[float, str]:
    """Loss on the validation days and text of the model."""
    lightgbm: Any = import_module("lightgbm")
    options: dict[str, Any] = {"objective": "binary", "learning_rate": 0.05, "num_leaves": leaves, "min_data_in_leaf": smallest, "seed": seed}
    options |= {"deterministic": True, "force_col_wise": True, "num_threads": 1, "verbose": -1}
    rows = lightgbm.Dataset(training.matrix, training.late, weight=training.weight, feature_name=list(training.columns))
    held = lightgbm.Dataset(validation.matrix, validation.late, weight=validation.weight, reference=rows)
    booster = lightgbm.train(options, rows, _TREES, valid_sets=[held], callbacks=[lightgbm.early_stopping(_PATIENCE, verbose=False)])
    return booster.best_score["valid_0"]["binary_logloss"], booster.model_to_string(num_iteration=booster.best_iteration)


RECIPE = LightGBM()
