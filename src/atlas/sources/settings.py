"""Where the sources of the company are."""

from __future__ import annotations

from pydantic import SecretStr
from pydantic_settings import SettingsConfigDict

from atlas.core.settings import ModuleSettings


class SourceSettings(ModuleSettings):
    model_config = SettingsConfigDict(env_prefix="ATLAS_SOURCES_")

    company_url: SecretStr | None = None
    """Address of the database, as SQLAlchemy writes it. Without it, the one that the simulated company left in its folder."""
