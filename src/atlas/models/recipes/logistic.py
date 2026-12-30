"""Logistic regression. Its file is a table of coefficients that a person can read."""

from __future__ import annotations

from importlib import import_module
from pathlib import Path
from typing import Any, Final, cast

import numpy as np
from pydantic import BaseModel, ConfigDict

from atlas.core.features import Floats
from atlas.core.models import LabeledRows, Model
from atlas.models import metrics

_FILE: Final = "model.json"
_PENALTIES: Final = (100.0, 10.0, 1.0, 0.1)
_CATEGORIES: Final = ("local_hour", "weekday", "parcel_type")
"""Columns whose number is a name: twice the hour is not twice the risk."""


class Number(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=False)

    column: str
    position: int
    mean: float
    scale: float
    coefficient: float
    """Per ``scale`` over the mean."""
    empty: float
    """What is added when there is no value."""


class Category(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=False)

    column: str
    position: int
    coefficients: dict[float, float]
    """By value. One that was never seen adds nothing."""


class LogisticModel(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=False)

    alpha: float
    """Strength of the L2 penalty, chosen with the validation days."""
    intercept: float
    numbers: tuple[Number, ...]
    categories: tuple[Category, ...]

    def predict(self, matrix: Floats) -> Floats:
        total = np.full(len(matrix), self.intercept)
        for number in self.numbers:
            value = matrix[:, number.position]
            total += np.where(np.isnan(value), number.empty, (value - number.mean) / number.scale * number.coefficient)
        for category in self.categories:
            for value, coefficient in category.coefficients.items():
                total += (matrix[:, category.position] == value) * coefficient
        return 1 / (1 + np.exp(-total))


class Logistic:
    name = "logistic"

    def fit(self, training: LabeledRows, validation: LabeledRows, seed: int) -> LogisticModel:
        """The fit has no chance in it, so the seed changes nothing."""
        linear: Any = import_module("sklearn.linear_model")  # the library has no types
        shape = _shape(training)
        design = _design(shape, training.matrix)
        found: list[tuple[float, LogisticModel]] = []
        for alpha in _PENALTIES:
            fitted = linear.LogisticRegression(alpha=alpha, max_iter=1000, tol=1e-6).fit(design, training.late, sample_weight=training.weight)
            model = _filled(shape, alpha, float(fitted.intercept_[0]), [float(value) for value in fitted.coef_[0]])
            found.append((metrics.log_loss(validation.late, model.predict(validation.matrix), validation.weight), model))
        return min(found, key=lambda item: item[0])[1]

    def save(self, model: Model, folder: Path) -> None:
        (folder / _FILE).write_text(cast("LogisticModel", model).model_dump_json(indent=1), encoding="utf-8")

    def load(self, folder: Path) -> LogisticModel:
        return LogisticModel.model_validate_json((folder / _FILE).read_bytes())


def _shape(training: LabeledRows) -> LogisticModel:
    """What the training days say of each column, still without coefficients."""
    numbers: list[Number] = []
    categories: list[Category] = []
    for position, column in enumerate(training.columns):
        values = training.matrix[:, position]
        known = values[~np.isnan(values)]
        if column in _CATEGORIES:
            categories.append(Category(column=column, position=position, coefficients=dict.fromkeys((float(value) for value in np.unique(known)), 0.0)))
        else:
            mean, spread = (float(known.mean()), float(known.std())) if len(known) else (0.0, 0.0)
            numbers.append(Number(column=column, position=position, mean=mean, scale=spread or 1.0, coefficient=0.0, empty=0.0))
    return LogisticModel(alpha=0, intercept=0, numbers=tuple(numbers), categories=tuple(categories))


def _design(shape: LogisticModel, matrix: Floats) -> Floats:
    """One column for each coefficient, in the order in which ``_filled`` takes them."""
    columns: list[Floats] = []
    for number in shape.numbers:
        value = matrix[:, number.position]
        columns += [np.where(np.isnan(value), 0.0, (value - number.mean) / number.scale), np.isnan(value).astype(np.float64)]
    for category in shape.categories:
        columns += [(matrix[:, category.position] == value).astype(np.float64) for value in category.coefficients]
    return np.column_stack(columns)


def _filled(shape: LogisticModel, alpha: float, intercept: float, coefficients: list[float]) -> LogisticModel:
    rest = iter(coefficients)
    numbers = tuple(number.model_copy(update={"coefficient": next(rest), "empty": next(rest)}) for number in shape.numbers)
    categories = tuple(category.model_copy(update={"coefficients": {value: next(rest) for value in category.coefficients}}) for category in shape.categories)
    return LogisticModel(alpha=alpha, intercept=intercept, numbers=numbers, categories=categories)


RECIPE = Logistic()
