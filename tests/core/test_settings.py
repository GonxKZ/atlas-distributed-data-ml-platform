"""Settings come from the environment, cannot change and refuse what nobody reads."""

from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import SecretStr, ValidationError
from pydantic_settings import SettingsConfigDict

from atlas.core.settings import ROOT, ModuleSettings, Profile, unknown_variables
from atlas.runtime import RuntimeSettings


class LakeSettings(ModuleSettings):
    model_config = SettingsConfigDict(env_prefix="ATLAS_LAKE_")
    profile: Profile = Profile.LIGHT
    commit_retries: int = 20
    secret_key: SecretStr = SecretStr("")


def test_values_come_typed_from_the_environment(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("ATLAS_LAKE_PROFILE", "full")
    (tmp_path / "atlas_lake_secret_key").write_text("hidden\n")
    settings = LakeSettings(_secrets_dir=tmp_path)  # pyright: ignore[reportCallIssue]
    assert settings.profile is Profile.FULL
    assert settings.secret_key.get_secret_value() == "hidden"
    assert "hidden" not in repr(settings)
    with pytest.raises(ValidationError):
        settings.commit_retries = 3  # type: ignore[misc]


def test_an_empty_variable_is_the_same_as_none(monkeypatch: pytest.MonkeyPatch) -> None:
    """It is what Compose passes for one that nobody has defined. As a value, an empty folder would be the current one."""
    monkeypatch.setenv("ATLAS_RUNTIME_HOME", "")
    monkeypatch.setenv("ATLAS_LAKE_COMMIT_RETRIES", "")
    assert RuntimeSettings().home == ROOT / "data"
    assert LakeSettings().commit_retries == 20
    assert LakeSettings().model_fields_set == set()


def test_a_wrong_value_and_a_wrong_name_are_both_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ATLAS_LAKE_COMMIT_RETRIES", "many")
    with pytest.raises(ValidationError):
        LakeSettings()
    environment = {"ATLAS_LAKE_COMMIT_RETRIES": "20", "ATLAS_LAKE_COMIT_RETRIES": "20", "PATH": "/bin"}
    assert unknown_variables(environment, [LakeSettings]) == ("ATLAS_LAKE_COMIT_RETRIES",)


def test_an_error_does_not_repeat_the_value_because_it_can_be_a_password(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ATLAS_LAKE_COMMIT_RETRIES", "hunter2")
    with pytest.raises(ValidationError) as caught:
        LakeSettings()
    assert "commit_retries" in str(caught.value)
    assert "hunter2" not in str(caught.value)
