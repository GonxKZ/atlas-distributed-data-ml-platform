"""What can change of the service without touching the code."""

from __future__ import annotations

from typing import Annotated

from pydantic import Field
from pydantic_settings import SettingsConfigDict

from atlas.core.settings import ModuleSettings


class ServingSettings(ModuleSettings):
    model_config = SettingsConfigDict(env_prefix="ATLAS_SERVING_")

    refresh_seconds: Annotated[float, Field(gt=0)] = 10
    """How often the service asks which version is in service. A lost notice would leave it with the old one for ever."""
