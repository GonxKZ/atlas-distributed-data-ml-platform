"""What the module of features offers. See ``atlas.modules.Features``."""

from __future__ import annotations

from collections.abc import Generator, Mapping
from contextlib import contextmanager
from datetime import date

from atlas.core.clock import Clock
from atlas.core.errors import ConfigurationError
from atlas.core.features import FeatureService, FeatureView, TrainingSet
from atlas.core.models import Period
from atlas.core.plugins import discover
from atlas.core.ports import OnlineStore
from atlas.core.settings import Paths, Profile
from atlas.features import history, parity, training
from atlas.features.process import PublisherProcess
from atlas.modules import Join, ParityReport
from atlas.runtime import Runtime

DEFINITIONS = "atlas.features.definitions"


def open_online_store(profile: Profile, paths: Paths, clock: Clock) -> OnlineStore:
    if profile is Profile.FULL:
        raise ConfigurationError("the full profile has no online store yet")
    from atlas.features.online import FeastStore  # Feast takes seconds to load, and most orders do not need it

    return FeastStore(paths.state / "online")


def views() -> Mapping[str, FeatureView]:
    return discover(DEFINITIONS, FeatureView)


def services() -> Mapping[str, FeatureService]:
    return discover(DEFINITIONS, FeatureService)


@contextmanager
def open_publisher(runtime: Runtime) -> Generator[PublisherProcess]:
    with runtime.locks.hold("publisher", wait=False) as lease:
        yield PublisherProcess(runtime, views(), services, lease)


def rebuild_history(runtime: Runtime, view: FeatureView) -> int:
    return history.rebuild(runtime, view)


def training_set(runtime: Runtime, period: Period, *, join: Join = Join.VISIBLE, at: Mapping[str, int] | None = None) -> TrainingSet:
    return training.read(runtime, views(), period, join, at)


def check_parity(runtime: Runtime, day: date) -> ParityReport:
    return parity.compare(runtime, services(), day)
