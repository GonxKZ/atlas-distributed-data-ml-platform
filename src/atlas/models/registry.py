"""Where the folders of the models are kept: MLflow, used as a library and without its server.

Only this file knows it. A model goes in as a plain folder, with none of the formats of MLflow, some of which run code when
they are loaded.
"""

from __future__ import annotations

import json
import logging
import os
from collections.abc import Mapping
from functools import cached_property
from importlib import import_module
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, Final

from atlas.core.addresses import sqlite
from atlas.core.errors import ConfigurationError
from atlas.core.features import FeatureService
from atlas.core.models import MODEL, Candidate, Recipe
from atlas.core.settings import Profile
from atlas.models import artifact
from atlas.models.artifact import Stored
from atlas.runtime import Runtime

CHAMPION: Final = "champion"
_FOLDER: Final = "model"


class Registry:
    def __init__(self, runtime: Runtime) -> None:
        if runtime.profile is Profile.FULL:
            raise ConfigurationError("the full profile has no store of models yet")
        self._paths, self._home = runtime.paths, (runtime.paths.state / "mlflow").resolve()

    @property
    def _address(self) -> str:
        return sqlite(self._home / "mlflow.db")

    @cached_property
    def _client(self) -> Any:
        self._home.mkdir(parents=True, exist_ok=True)
        os.environ.setdefault("MLFLOW_ENABLE_ARTIFACTS_PROGRESS_BAR", "false")
        mlflow = import_module("mlflow")
        for name in ("mlflow", "alembic"):  # they tell every table that they create
            logging.getLogger(name).setLevel(logging.WARNING)
        return mlflow.MlflowClient(tracking_uri=self._address, registry_uri=self._address)

    def versions(self) -> Mapping[int, str]:
        """The digest of each version."""
        return {int(version.version): version.tags["sha256"] for version in self._client.search_model_versions(f"name='{MODEL}'")}

    def store(self, candidate: Candidate) -> int:
        """Keep the folder with its numbers and return its version. The same folder twice has one version."""
        stored = next((version for version, sha256 in self.versions().items() if sha256 == candidate.sha256), None)
        if stored is not None:
            return stored
        experiment = self._client.get_experiment_by_name(MODEL)
        where = experiment.experiment_id if experiment else self._client.create_experiment(MODEL, artifact_location=(self._home / "artifacts").as_uri())
        run = self._client.create_run(where, tags={"recipe": candidate.recipe, "git_commit": candidate.git_commit}).info
        details = {"service": candidate.service, "seed": candidate.seed, "data_digest": candidate.data_digest}
        details |= {"training_snapshots": json.dumps(dict(candidate.training_snapshots), sort_keys=True)}
        for name, value in details.items():
            self._client.log_param(run.run_id, name, value)
        for name, value in candidate.metrics.items():
            self._client.log_metric(run.run_id, f"validation_{name}", value)
        self._client.log_artifacts(run.run_id, str(candidate.folder), _FOLDER)
        self._client.set_terminated(run.run_id)
        if not self._client.search_registered_models(f"name='{MODEL}'"):
            self._client.create_registered_model(MODEL)
        tags = {"sha256": candidate.sha256, "recipe": candidate.recipe}
        return int(self._client.create_model_version(MODEL, source=f"{run.artifact_uri}/{_FOLDER}", run_id=run.run_id, tags=tags).version)

    def open(self, version: int, sha256: str, recipes: Mapping[str, Recipe], services: Mapping[str, FeatureService]) -> Stored:
        """Bring a copy, and read it only if it is the one that was registered."""
        self._paths.work.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(prefix="model-", dir=self._paths.work) as copy:
            source = self._client.get_model_version(MODEL, str(version)).source
            folder = import_module("mlflow.artifacts").download_artifacts(artifact_uri=source, dst_path=copy, tracking_uri=self._address)
            return artifact.read(Path(folder), sha256, recipes, services)

    def alias(self) -> int | None:
        found = self._client.search_registered_models(f"name='{MODEL}'")
        aliases: Mapping[str, str] = found[0].aliases if found else {}
        return int(aliases[CHAMPION]) if CHAMPION in aliases else None

    def point(self, version: int) -> None:
        self._client.set_registered_model_alias(MODEL, CHAMPION, str(version))
