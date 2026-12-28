"""How much a source may get wrong."""

from __future__ import annotations

from pydantic import Field
from pydantic_settings import SettingsConfigDict

from atlas.core.settings import ModuleSettings


class IngestionSettings(ModuleSettings):
    model_config = SettingsConfigDict(env_prefix="ATLAS_INGESTION_")

    rejected_share: float = Field(default=0.05, ge=0, le=1)
    """A piece with more wrong rows than this does not enter: it is a source that changed, not a few typing mistakes."""
