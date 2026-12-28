"""Every recipe learns from the same rows, leaves only text on disk and predicts the same when it comes back."""

from __future__ import annotations

import json
from importlib import import_module
from pathlib import Path
from typing import Any

import numpy as np
import pytest

from atlas.core.errors import ConfigurationError
from atlas.core.features import TrainingSet
from atlas.core.models import LabeledRows, Recipe
from atlas.models import metrics
from atlas.models.api import recipes
from atlas.models.training import rows_of

from .conftest import SERVICE, SPLIT, truth

RECIPES = recipes()


@pytest.fixture(scope="module")
def blocks(data: TrainingSet) -> tuple[LabeledRows, LabeledRows, LabeledRows]:
    return rows_of(data, SERVICE, SPLIT.training), rows_of(data, SERVICE, SPLIT.validation), rows_of(data, SERVICE, SPLIT.test)


def test_the_three_that_the_first_run_needs_are_there() -> None:
    assert RECIPES.keys() == {"courier_rate", "logistic", "lightgbm"}


@pytest.mark.parametrize("recipe", RECIPES.values(), ids=RECIPES)
def test_a_model_comes_back_from_text(recipe: Recipe, blocks: tuple[LabeledRows, LabeledRows, LabeledRows], tmp_path: Path) -> None:
    training, validation, test = blocks
    model = recipe.fit(training, validation, 7)
    expected = model.predict(test.matrix)
    assert expected.shape == test.late.shape
    assert ((expected > 0) & (expected < 1)).all()
    folders = tmp_path / "a", tmp_path / "b"
    for folder in folders:
        folder.mkdir()
    recipe.save(model, folders[0])
    recipe.save(recipe.fit(training, validation, 7), folders[1])
    files = sorted(path.name for path in folders[0].iterdir())
    assert files
    assert all(path.read_text(encoding="utf-8") for path in folders[0].iterdir()), "only text"
    assert [(folders[0] / name).read_bytes() for name in files] == [(folders[1] / name).read_bytes() for name in files], "the same data gives the same bytes"
    assert np.allclose(recipe.load(folders[0]).predict(test.matrix), expected, rtol=0, atol=1e-12)


def test_the_recipes_get_near_the_best_that_can_be_known(blocks: tuple[LabeledRows, LabeledRows, LabeledRows]) -> None:
    training, validation, test = blocks
    found = {name: metrics.auc(test.late, recipe.fit(training, validation, 7).predict(test.matrix), test.weight) for name, recipe in RECIPES.items()}
    ceiling = metrics.auc(test.late, truth(test.matrix), test.weight)
    assert found["courier_rate"] > 0.6
    assert min(found["logistic"], found["lightgbm"]) > max(ceiling, found["courier_rate"] + 0.1) - 0.05


def test_the_regression_is_the_one_of_the_books(blocks: tuple[LabeledRows, LabeledRows, LabeledRows], tmp_path: Path) -> None:
    """Against scikit-learn from end to end, where there are no empty values, with the setting that the recipe chose."""
    training, validation, test = blocks
    full = [LabeledRows(b.columns, np.nan_to_num(b.matrix, nan=0.2), b.late, np.ones(len(b.late))) for b in (training, validation, test)]
    recipe = RECIPES["logistic"]
    model = recipe.fit(full[0], full[1], 7)
    recipe.save(model, tmp_path)
    chosen = json.loads(next(tmp_path.iterdir()).read_text(encoding="utf-8"))["alpha"]
    names = {name: position for position, name in enumerate(training.columns)}
    categories = [names[name] for name in ("local_hour", "weekday", "parcel_type")]
    numbers = [position for position in names.values() if position not in categories]
    compose, linear, pipeline, before = (import_module(f"sklearn.{name}") for name in ("compose", "linear_model", "pipeline", "preprocessing"))
    design = compose.make_column_transformer((before.StandardScaler(), numbers), (before.OneHotEncoder(handle_unknown="ignore"), categories))
    book: Any = pipeline.make_pipeline(design, linear.LogisticRegression(alpha=chosen, max_iter=1000, tol=1e-6)).fit(full[0].matrix, full[0].late)
    assert np.allclose(model.predict(full[2].matrix), book.predict_proba(full[2].matrix)[:, 1], atol=1e-3)


def test_an_unknown_courier_gets_the_general_rate(blocks: tuple[LabeledRows, LabeledRows, LabeledRows]) -> None:
    training, validation, _ = blocks
    model = RECIPES["courier_rate"].fit(training, validation, 7)
    row = np.full((1, len(training.columns)), np.nan)
    assert model.predict(row)[0] == pytest.approx(np.average(training.late, weights=training.weight))


def test_what_was_never_seen_does_not_break_a_model(blocks: tuple[LabeledRows, LabeledRows, LabeledRows]) -> None:
    training, validation, test = blocks
    strange = test.matrix[:3].copy()
    strange[0] = np.nan
    strange[1, training.columns.index("parcel_type")] = 99
    strange[2, training.columns.index("local_hour")] = 3
    for recipe in RECIPES.values():
        scores = recipe.fit(training, validation, 7).predict(strange)
        assert ((scores > 0) & (scores < 1)).all(), recipe.name


def test_the_courier_rate_needs_its_column(blocks: tuple[LabeledRows, LabeledRows, LabeledRows]) -> None:
    training = blocks[0]
    without = LabeledRows(training.columns[:3], training.matrix[:, :3], training.late, training.weight)
    with pytest.raises(ConfigurationError, match="late_rate_28d"):
        RECIPES["courier_rate"].fit(without, without, 7)
