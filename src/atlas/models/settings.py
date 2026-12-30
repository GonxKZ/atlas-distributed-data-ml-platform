"""What can change of the models without touching the code."""

from __future__ import annotations

from typing import Annotated

from pydantic import Field
from pydantic_settings import SettingsConfigDict

from atlas.core.settings import ModuleSettings


class ModelSettings(ModuleSettings):
    model_config = SettingsConfigDict(env_prefix="ATLAS_MODELS_")

    shadow_hours: Annotated[float, Field(ge=0)] = 24
    """How long a candidate has to score real requests before it can be approved."""
    git_commit: str | None = None
    """Commit of the code, for an image without its repository. In a clone Git gives it."""
