"""The same numbers as scikit-learn, with weights, and days drawn whole."""

from __future__ import annotations

from importlib import import_module
from typing import Any

import numpy as np
import pytest

from atlas.models import metrics

BOOK: Any = import_module("sklearn.metrics")


def _case(seed: int) -> tuple[metrics.Floats, metrics.Floats, metrics.Floats, metrics.Floats]:
    random = np.random.default_rng(seed)
    rows = 300
    late = (random.random(rows) < 0.2).astype(float)
    score = np.round(np.clip(random.normal(0.2 + 0.1 * late, 0.1), 0.001, 0.999), 2)  # with ties
    return late, score, random.choice([1.0, 10.0], rows, p=[0.9, 0.1]), random.integers(0, 6, rows).astype(float)


@pytest.mark.parametrize("seed", range(8))
def test_they_agree_with_scikit_learn(seed: int) -> None:
    late, score, weight, day = _case(seed)
    assert metrics.auc(late, score, weight) == pytest.approx(BOOK.roc_auc_score(late, score, sample_weight=weight), abs=1e-12)
    assert metrics.log_loss(late, score, weight) == pytest.approx(BOOK.log_loss(late, score, sample_weight=weight), abs=1e-12)
    assert metrics.brier(late, score, weight) == pytest.approx(BOOK.brier_score_loss(late, score, sample_weight=weight), abs=1e-12)
    assert metrics.calibration_gap(late, score, weight) == pytest.approx(np.average(score, weights=weight) / np.average(late, weights=weight) - 1)
    pairs = metrics.day_pairs(late, score, weight, day)
    assert metrics.resampled_auc(pairs, np.ones((1, 6)))[0] == pytest.approx(metrics.auc(late, score, weight), abs=1e-12)


def test_drawing_a_day_twice_is_repeating_its_rows() -> None:
    late, score, weight, day = _case(1)
    drawn = np.array([[2.0, 0, 1, 1, 0, 2]])
    times = drawn[0][day.astype(int)].astype(int)
    repeated = [np.repeat(column, times) for column in (late, score, weight)]
    pairs = metrics.day_pairs(late, score, weight, day)
    assert metrics.resampled_auc(pairs, drawn)[0] == pytest.approx(metrics.auc(*repeated), abs=1e-12)
    sums = metrics.by_day(weight * score, day)
    assert (drawn @ sums)[0] == pytest.approx((repeated[2] * repeated[1]).sum())


def test_the_draws_are_whole_days_and_can_be_repeated() -> None:
    draws = metrics.draws(9, seed=3)
    assert draws.shape == (metrics.RESAMPLES, 9)
    assert set(draws.sum(axis=1)) == {9.0}
    assert (draws == metrics.draws(9, seed=3)).all()


def test_an_impossible_probability_costs_much_and_not_infinity() -> None:
    assert 10 < metrics.log_loss(np.array([1.0]), np.array([0.0]), np.array([1.0])) < 100
