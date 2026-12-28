"""What the module of features offers. See ``atlas.modules.Features``."""

from __future__ import annotations

from collections.abc import Mapping

from atlas.core.clock import Clock
from atlas.core.errors import ConfigurationError
from atlas.core.features import FeatureService, FeatureView
from atlas.core.plugins import discover
from atlas.core.ports import OnlineStore
from atlas.core.settings import Paths, Profile
from atlas.features.online import FeastStore

DEFINITIONS = "atlas.features.definitions"


def open_online_store(profile: Profile, paths: Paths, clock: Clock) -> OnlineStore:
    if profile is Profile.FULL:
        raise ConfigurationError("the full profile has no online store yet")
    return FeastStore(paths.state / "online")


def views() -> Mapping[str, FeatureView]:
    return discover(DEFINITIONS, FeatureView)


def services() -> Mapping[str, FeatureService]:
    return discover(DEFINITIONS, FeatureService)
