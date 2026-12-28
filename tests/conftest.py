"""An installation of the light profile in a temporary folder, with a clock that only the test moves."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest

from atlas.core.clock import DAY, ManualClock
from atlas.core.control import CONTROL
from atlas.core.settings import Paths, Profile
from atlas.runtime import Runtime, open_runtime

MIDNIGHT = 1_780_000_000_000_000 // DAY * DAY
FOLDER = "L'año 100% #1"
"""People do give names like this one to their folders, and each character means something in an address."""


@pytest.fixture
def clock() -> ManualClock:
    return ManualClock(MIDNIGHT)


@pytest.fixture
def runtime(tmp_path: Path, clock: ManualClock) -> Iterator[Runtime]:
    with open_runtime(profile=Profile.LIGHT, paths=Paths(tmp_path / FOLDER), clock=clock) as runtime:
        yield runtime


@pytest.fixture
def recorded(runtime: Runtime) -> Runtime:
    """The same installation with the tables of ``control``, where every step leaves its line. It has no table in the lake."""
    CONTROL.create_all(runtime.control)
    return runtime


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption("--docker", action="store_true", help="run also the tests that start containers")


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    if not config.getoption("--docker"):
        for item in items:
            if item.get_closest_marker("docker"):
                item.add_marker(pytest.mark.skip(reason="it starts containers: use --docker"))
