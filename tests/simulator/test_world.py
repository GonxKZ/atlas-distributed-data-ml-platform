"""The world is the one of the reference generator, where the limits of the gates were set, plus what surrounds it."""

from __future__ import annotations

from dataclasses import replace

import numpy as np
import pytest

from atlas.core.clock import DAY, HOUR, MINUTE
from atlas.core.errors import ConfigurationError
from atlas.modules import Change, ChangeKind, WorldSpec
from atlas.simulator.world import build_world

START = 1_780_000_000_000_000 // DAY * DAY
SMALL = WorldSpec(seed=11, start=START, days=20, parcels_per_day=40, live_from=START + 18 * DAY)


@pytest.mark.parametrize(
    ("spec", "late", "risk", "loaded", "distance", "types"),
    [
        (replace(SMALL, seed=7, days=60, parcels_per_day=300), 3067, 3019.1711650321513, 12828795.793610414, 107825.54748846355, [4523, 6230, 4504, 2212, 531]),
        (SMALL, 140, 132.5386302666591, 190924.1549536206, 4849.010895815307, [222, 282, 186, 84, 26]),
    ],
    ids=["light run", "small"],
)
def test_the_world_is_the_reference_one(spec: WorldSpec, late: int, risk: float, loaded: float, distance: float, types: list[int]) -> None:
    """The figures come from ``World(seed, days, parcels)`` of the generator with which the gates were studied."""
    parcels = build_world(spec).parcels
    assert int(parcels.late.sum()) == late
    assert float(parcels.risk.sum()) == pytest.approx(risk, rel=1e-12)
    assert float((parcels.loaded_at - spec.start).sum()) / HOUR == pytest.approx(loaded, rel=1e-9)
    assert float(parcels.distance_km.sum()) == pytest.approx(distance, rel=1e-12)
    assert np.bincount(parcels.kind).tolist() == types


def test_the_offline_share_changes_the_uploads_and_nothing_else() -> None:
    usual, never = build_world(SMALL), build_world(replace(SMALL, offline_share=0.0))
    assert np.array_equal(usual.parcels.risk, never.parcels.risk)
    assert np.array_equal(usual.incidents.happened_at, never.incidents.happened_at)
    delay = usual.incidents.uploaded_at - usual.incidents.happened_at
    assert np.mean(delay >= HOUR // 2) == pytest.approx(0.30, abs=0.02)
    assert delay.max() <= 9 * HOUR
    assert (never.incidents.uploaded_at - never.incidents.happened_at).max() <= MINUTE


def test_a_late_parcel_arrives_after_its_promise_and_one_that_is_sent_apart_before_it() -> None:
    parcels = build_world(SMALL).parcels
    assert (parcels.arrives_late_at > parcels.promised_at).all()
    assert (parcels.arrives_on_time_at <= parcels.promised_at).all()
    assert (parcels.arrives_on_time_at > parcels.loaded_at).all()


def test_an_order_exists_before_its_parcel_and_a_few_are_corrected() -> None:
    parcels = build_world(replace(SMALL, parcels_per_day=300)).parcels
    assert (parcels.created_at < parcels.loaded_at).all()
    corrected = parcels.corrected_at > 0
    assert np.mean(corrected) == pytest.approx(0.03, abs=0.01)
    after = (parcels.corrected_at - parcels.created_at)[corrected]
    assert after.min() >= 10 * MINUTE
    assert after.max() <= 48 * HOUR
    assert (parcels.first_distance_km[~corrected] == parcels.distance_km[~corrected]).all()
    assert (parcels.first_distance_km[corrected] != parcels.distance_km[corrected]).all()
    assert abs(np.mean(parcels.late[corrected]) - np.mean(parcels.late[~corrected])) < 0.1, "a correction says nothing about the outcome"
    hidden = parcels.visible_after
    assert hidden.min() >= 0
    assert HOUR < hidden.max() <= 90 * MINUTE


def test_a_world_that_does_not_make_sense_is_refused() -> None:
    for wrong in (
        replace(SMALL, start=START + 1),
        replace(SMALL, live_from=START - DAY),
        replace(SMALL, live_from=START + 21 * DAY),
        replace(SMALL, changes=(Change(ChangeKind.STRIKE, START + DAY),)),
    ):
        with pytest.raises(ConfigurationError):
            build_world(wrong)
