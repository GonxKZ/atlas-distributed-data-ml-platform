"""Where the sources of the company are."""

from __future__ import annotations

from pydantic import PositiveInt, SecretStr
from pydantic_settings import SettingsConfigDict

from atlas.core.settings import ModuleSettings


class SourceSettings(ModuleSettings):
    model_config = SettingsConfigDict(env_prefix="ATLAS_SOURCES_")

    company_url: SecretStr | None = None
    """Address of the database, as SQLAlchemy writes it. Without it, the one that the simulated company left in its folder."""
    largest_file_mb: PositiveInt = 256
    """A file is read whole. One that is larger than this is refused before it is opened."""
