"""Configuration: one frozen class per module, filled from the environment and from mounted secrets.

A module declares its own class with its own prefix, so adding a setting never touches a shared file. A misspelled
variable would be ignored in silence; ``unknown_variables`` is what ``atlas config check`` uses to refuse it.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Final

from pydantic_settings import BaseSettings, SettingsConfigDict

from atlas.core.errors import ConfigurationError

PREFIX: Final = "ATLAS_"
SECRETS: Final = Path("/run/secrets")
ROOT: Final = Path(__file__).resolve().parents[3]


def asset(folder: str) -> Path:
    """A folder of the repository that is not Python: ``contracts``, ``schemas`` or ``transform``.

    Atlas runs from a clone or from its image, which has the same layout. It is not published as a wheel.
    """
    path = ROOT / folder
    if not path.is_dir():
        raise ConfigurationError(f"{path} is missing: Atlas needs the whole repository, not only its Python package")
    return path


class Profile(StrEnum):
    LIGHT = "light"
    """One Python process, files and SQLite. No containers."""
    FULL = "full"
    """The services of ``infra/stack``."""


@dataclass(frozen=True, slots=True)
class Paths:
    """Folders of one installation, under a single root that Git ignores."""

    home: Path

    @property
    def feed(self) -> Path:
        """Where the simulated company leaves its files."""
        return self.home / "feed"

    @property
    def lake(self) -> Path:
        """Catalog and tables of the light profile."""
        return self.home / "lake"

    @property
    def state(self) -> Path:
        """Databases, event log and checkpoints of the light profile, and the ledger of every source."""
        return self.home / "state"

    @property
    def work(self) -> Path:
        """What can be deleted between two runs: dbt output, downloaded models, candidates that were not registered."""
        return self.home / "work"


class ModuleSettings(BaseSettings):
    """Base of every settings class. Subclasses add ``env_prefix="ATLAS_<MODULE>_"`` to their ``model_config``.

    An empty variable counts as none: it is what Compose passes for one that nobody has defined.
    """

    model_config = SettingsConfigDict(
        frozen=True, extra="ignore", env_ignore_empty=True, hide_input_in_errors=True, secrets_dir=SECRETS if SECRETS.is_dir() else None
    )


def variables(settings: type[ModuleSettings]) -> frozenset[str]:
    prefix = settings.model_config.get("env_prefix") or ""
    if not prefix.startswith(PREFIX):
        raise TypeError(f"{settings.__name__} needs an env_prefix that starts with {PREFIX}")
    return frozenset(f"{prefix}{name}".upper() for name in settings.model_fields)


def unknown_variables(environment: Mapping[str, str], known: Iterable[type[ModuleSettings]]) -> tuple[str, ...]:
    """Variables that look like ours and that no module reads."""
    expected = frozenset[str]().union(*(variables(settings) for settings in known))
    return tuple(sorted(name for name in environment if name.upper().startswith(PREFIX) and name.upper() not in expected))
