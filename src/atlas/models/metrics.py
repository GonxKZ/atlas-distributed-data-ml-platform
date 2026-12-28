"""How good some probabilities are. Each row counts by its weight, and the intervals come from drawing whole days.

The parcels of a day share traffic and incidents. Drawing them one by one, as if they were independent, would give
intervals that are too narrow.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Final

import numpy as np
from numpy.typing import NDArray

from atlas.core.features import Floats

RESAMPLES: Final = 2000


@dataclass(frozen=True, slots=True)
class DayPairs:
    """What the AUC of any draw of days needs, counted once: afterwards each draw costs a product of small matrices."""

    ordered: Floats
    """By day of the late parcel and day of the punctual one, the weight of the pairs that the score orders well. A tie is half."""
    late: Floats
    punctual: Floats


def day_pairs(late: Floats, score: Floats, weight: Floats, day: NDArray[Any]) -> DayPairs:
    days, group = np.unique(day, return_inverse=True)
    positive = late == 1
    ordered = np.zeros((len(days), len(days)))
    for column in range(len(days)):
        rows = ~positive & (group == column)
        order = np.argsort(score[rows])
        reference, below = score[rows][order], np.concatenate([[0.0], np.cumsum(weight[rows][order])])
        beaten = below[np.searchsorted(reference, score[positive], "left")] + below[np.searchsorted(reference, score[positive], "right")]
        ordered[:, column] = np.bincount(group[positive], weight[positive] * beaten / 2, len(days))
    return DayPairs(ordered, by_day(weight * positive, day), by_day(weight * ~positive, day))


def resampled_auc(pairs: DayPairs, draws: Floats) -> Floats:
    """One AUC for each row of ``draws``, which says how many times each day comes out."""
    return np.einsum("bd,de,be->b", draws, pairs.ordered, draws) / ((draws @ pairs.late) * (draws @ pairs.punctual))


def draws(days: int, seed: int, times: int = RESAMPLES) -> Floats:
    return np.random.default_rng(seed).multinomial(days, np.full(days, 1 / days), times).astype(np.float64)


def by_day(values: Floats, day: NDArray[Any]) -> Floats:
    """Sum of each day, in the order of the days."""
    return np.bincount(np.unique(day, return_inverse=True)[1], values)


def auc(late: Floats, score: Floats, weight: Floats) -> float:
    """Probability that a late parcel gets a higher score than a punctual one."""
    return float(resampled_auc(day_pairs(late, score, weight, np.zeros(len(late))), np.ones((1, 1)))[0])


def log_loss(late: Floats, score: Floats, weight: Floats) -> float:
    safe = np.clip(score, np.finfo(np.float64).eps, 1 - np.finfo(np.float64).eps)
    return float(np.average(-np.where(late == 1, np.log(safe), np.log1p(-safe)), weights=weight))


def brier(late: Floats, score: Floats, weight: Floats) -> float:
    return float(np.average((score - late) ** 2, weights=weight))


def calibration_gap(late: Floats, score: Floats, weight: Floats) -> float:
    """0.1 is announcing a tenth more late parcels than there were."""
    return float((weight * score).sum() / (weight * late).sum() - 1)
