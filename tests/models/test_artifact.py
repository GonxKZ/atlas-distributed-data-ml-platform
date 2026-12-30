"""The folder of a model: nothing in it runs, and nothing that has changed is read."""

from __future__ import annotations

import json
import pickle
from pathlib import Path

import pytest

from atlas.core.errors import RefusedError
from atlas.core.features import TrainingSet
from atlas.core.models import Candidate
from atlas.models import artifact, training
from atlas.models.api import recipes, train
from atlas.runtime import Runtime

from .conftest import SERVICE, SPLIT


@pytest.fixture
def candidate(recorded: Runtime, data: TrainingSet) -> Candidate:
    return train(recorded, "logistic", SERVICE, data, SPLIT, 7)


def _digest_of(folder: Path) -> str:
    return artifact.digest(folder)


def test_a_folder_says_everything_needed_to_repeat_it(candidate: Candidate, data: TrainingSet) -> None:
    manifest = json.loads((candidate.folder / "manifest.json").read_text(encoding="utf-8"))
    assert (manifest["recipe"], manifest["service"], manifest["seed"]) == ("logistic", "late_delivery_v1", 7)
    assert manifest["columns"] == list(SERVICE.columns)
    assert manifest["data_digest"] == candidate.data_digest == data.digest()
    assert manifest["split"]["test"] == [SPLIT.test.start, SPLIT.test.end]
    assert manifest["git_commit"] == candidate.git_commit
    assert manifest["metrics"] == dict(candidate.metrics)
    assert candidate.metrics.keys() >= {"auc", "log_loss", "brier", "calibration_gap"}
    assert {path.name for path in candidate.folder.iterdir()} == {"manifest.json", "golden.json", "model.json"}
    assert str(Path.home()) not in "".join(path.read_text(encoding="utf-8") for path in candidate.folder.iterdir())


def test_the_same_data_and_seed_give_the_same_folder(recorded: Runtime, candidate: Candidate, data: TrainingSet) -> None:
    again = train(recorded, "logistic", SERVICE, data, SPLIT, 7)
    assert (again.sha256, again.folder) == (candidate.sha256, candidate.folder)


def test_the_test_days_do_not_change_the_model(recorded: Runtime, candidate: Candidate, data: TrainingSet) -> None:
    cut = data.select(data.requests.requested_at < SPLIT.test.start)
    model = train(recorded, "logistic", SERVICE, cut, SPLIT, 7).folder / "model.json"
    assert model.read_bytes() == (candidate.folder / "model.json").read_bytes()


def test_it_comes_back_and_repeats_its_golden_requests(candidate: Candidate, data: TrainingSet) -> None:
    stored = artifact.read(candidate.folder, candidate.sha256, recipes(), {SERVICE.name: SERVICE})
    assert stored.service is SERVICE
    assert stored.split == SPLIT
    assert stored.data_digest == candidate.data_digest
    assert len(json.loads((candidate.folder / "golden.json").read_text(encoding="utf-8"))["scores"]) == artifact.GOLDEN


@pytest.mark.parametrize("change", ["one byte", "one more file", "one file less", "two names swapped"])
def test_a_folder_that_changed_is_not_read(candidate: Candidate, change: str) -> None:
    model, golden = candidate.folder / "model.json", candidate.folder / "golden.json"
    if change == "one byte":
        model.write_bytes(model.read_bytes().replace(b"1", b"2", 1))
    elif change == "one more file":
        (candidate.folder / "more.txt").write_text("", encoding="utf-8")
    elif change == "one file less":
        golden.unlink()
    else:
        other = candidate.folder / "other"
        model.rename(other)
        golden.rename(model)
        other.rename(golden)
    with pytest.raises(RefusedError, match="digest"):
        artifact.read(candidate.folder, candidate.sha256, recipes(), {SERVICE.name: SERVICE})


def test_a_model_that_answers_something_else_is_not_served(candidate: Candidate) -> None:
    """The file is the registered one, but the code around it no longer gives what it gave when it was trained."""
    golden = candidate.folder / "golden.json"
    saved = json.loads(golden.read_text(encoding="utf-8"))
    saved["scores"][3] += 0.01
    golden.write_text(json.dumps(saved), encoding="utf-8")
    with pytest.raises(RefusedError, match="golden"):
        artifact.read(candidate.folder, _digest_of(candidate.folder), recipes(), {SERVICE.name: SERVICE})


class _Bomb:
    def __init__(self, mark: Path) -> None:
        self.mark = mark

    def __reduce__(self) -> tuple[object, tuple[Path]]:
        return Path.touch, (self.mark,)


@pytest.mark.parametrize("recipe", recipes())
def test_loading_a_model_runs_nothing(recorded: Runtime, data: TrainingSet, recipe: str, tmp_path: Path) -> None:
    """Even if somebody registers a file that would run code when Python opens it as an object."""
    folder, mark = train(recorded, recipe, SERVICE, data, SPLIT, 7).folder, tmp_path / "it ran"
    model = next(path for path in folder.iterdir() if path.name.startswith("model."))
    model.write_bytes(pickle.dumps(_Bomb(mark)))
    with pytest.raises(RefusedError):
        artifact.read(folder, _digest_of(folder), recipes(), {SERVICE.name: SERVICE})
    assert not mark.exists()


@pytest.mark.parametrize("field", ["recipe", "service"])
def test_a_manifest_cannot_ask_for_what_does_not_exist(candidate: Candidate, field: str) -> None:
    manifest = candidate.folder / "manifest.json"
    manifest.write_text(json.dumps(json.loads(manifest.read_text(encoding="utf-8")) | {field: "../../etc"}), encoding="utf-8")
    with pytest.raises(RefusedError, match=field):
        artifact.read(candidate.folder, _digest_of(candidate.folder), recipes(), {SERVICE.name: SERVICE})


def test_a_model_needs_both_outcomes(recorded: Runtime, data: TrainingSet) -> None:
    punctual = data.select(data.late == 0)
    with pytest.raises(RefusedError, match="late"):
        train(recorded, "logistic", SERVICE, punctual, SPLIT, 7)


def test_the_commit_can_come_from_the_image(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ATLAS_MODELS_GIT_COMMIT", "a" * 40)
    assert training.commit() == "a" * 40
