"""An installation of the light profile in a temporary folder, with a clock that only the test moves."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest

from atlas.core.clock import DAY, ManualClock
from atlas.core.settings import Paths, Profile
from atlas.runtime import Runtime, open_runtime

MIDNIGHT = 1_780_000_000_000_000 // DAY * DAY


@pytest.fixture
def clock() -> ManualClock:
    return ManualClock(MIDNIGHT)


@pytest.fixture
def runtime(tmp_path: Path, clock: ManualClock) -> Iterator[Runtime]:
    with open_runtime(profile=Profile.LIGHT, paths=Paths(tmp_path), clock=clock) as runtime:
        yield runtime
