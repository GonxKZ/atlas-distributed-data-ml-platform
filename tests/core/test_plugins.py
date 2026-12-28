"""A new piece is a new file: it appears by itself, and one that has the name of another is refused. The orders are in ``tests/cli``."""

from __future__ import annotations

import sys
from collections.abc import Callable, Collection, Iterator
from importlib import import_module
from pathlib import Path

import pytest

from atlas.core.errors import ConfigurationError
from atlas.features.api import services, views
from atlas.ingestion.api import sources
from atlas.models.api import recipes
from atlas.models.evaluation import gates

CONNECTOR = """
from atlas.core.ports import Repeats
class New:
    name, version, contract, repeats = {name!r}, "1", {name!r}, Repeats.SAME
    def pieces(self, paths, mark, now): return iter(())
    def read(self, paths, piece): return iter(())
CONNECTOR = New()
"""
VIEW = """
from atlas.core.features import Entity, FeatureView, Reads
NEW = FeatureView({name!r}, Entity.ZONE, ("x",), 1, "gold.x", Reads.APPENDS, "at")
"""
SERVICE = """
from atlas.core.features import FeatureService
NEW = FeatureService({name!r}, ("distance_km",), ())
"""
RECIPE = """
class New:
    name = {name!r}
    def fit(self, training, validation, seed): raise NotImplementedError
    def save(self, model, folder): raise NotImplementedError
    def load(self, folder): raise NotImplementedError
RECIPE = New()
"""
GATE = """
class New:
    name = {name!r}
    def check(self, trial): raise NotImplementedError
GATE = New()
"""

type Names = Callable[[], Collection[str]]
PIECES: dict[str, tuple[str, str, Names, str]] = {
    "connector": ("atlas.sources.connectors", CONNECTOR, sources, "orders"),
    "view": ("atlas.features.definitions", VIEW, views, "hub_activity_v1"),
    "service": ("atlas.features.definitions", SERVICE, services, "late_delivery_v1"),
    "recipe": ("atlas.models.recipes", RECIPE, recipes, "logistic"),
    "gate": ("atlas.models.gates", GATE, gates, "time"),
}


@pytest.fixture(params=[*PIECES.values()], ids=[*PIECES])
def piece(request: pytest.FixtureRequest, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[tuple[Path, str, Names, str]]:
    """A folder that counts as part of the package of a kind of piece."""
    package, code, names, known = request.param
    root = import_module(package)
    monkeypatch.setattr(root, "__path__", [*root.__path__, str(tmp_path)])
    yield tmp_path, code, names, known
    for name in [name for name in sys.modules if name.startswith(f"{package}.zz_")]:
        del sys.modules[name]


def test_a_file_is_enough(piece: tuple[Path, str, Names, str]) -> None:
    folder, code, names, known = piece
    before = set(names())
    (folder / "zz_new.py").write_text(code.format(name="brand_new"))
    assert set(names()) == before | {"brand_new"}
    assert known in before


def test_two_cannot_have_the_same_name(piece: tuple[Path, str, Names, str]) -> None:
    folder, code, names, known = piece
    (folder / "zz_again.py").write_text(code.format(name=known))
    with pytest.raises(ConfigurationError, match=known):
        names()


def test_one_that_does_not_import_is_not_left_out_in_silence(piece: tuple[Path, str, Names, str]) -> None:
    folder, _, names, _ = piece
    (folder / "zz_broken.py").write_text("import something_that_does_not_exist")
    with pytest.raises(ModuleNotFoundError):
        names()
