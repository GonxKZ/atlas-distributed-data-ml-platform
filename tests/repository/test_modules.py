"""Who may import whom, who may look at the clock and who may see the truth. Nobody would notice if these were broken."""

from __future__ import annotations

import ast
import re
from collections.abc import Iterator
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
ATLAS = ROOT / "src" / "atlas"
EVERYBODY = {"core", "modules", "runtime"}
MAY_IMPORT: dict[str, set[str]] = {
    "core": set(),
    "modules": {"core", "runtime"},
    "runtime": {"core", "events", "features", "lake", "lineage"},
    "simulator": {"events"},
    "ingestion": {"sources"},
    "transforms": {"lake"},
    "streaming": set(),
    "lake": set(),
    "events": set(),
    "sources": set(),
    "quality": set(),
    "features": {"events"},
    "models": {"features"},
    "serving": {"features", "models"},
    "monitoring": {"features", "models"},
    "lineage": {"events", "features"},
    "backfill": {"lake", "transforms"},
    "cli": {"lake"},
}
"""Besides itself and, for all but the first three, ``core``, ``modules`` and ``runtime``.

The runtime builds the ports of four modules, and ``atlas migrate`` is an order of the lake.
"""
SEES_EVERYTHING = {"orchestration", "demo"}
SHARED = {"events.operator", "features.matrix", "models.metrics"}
"""What can be imported from another module besides its ``api``."""


def _files() -> Iterator[tuple[str, Path]]:
    for path in sorted(ATLAS.rglob("*.py")):
        module = path.relative_to(ATLAS).parts[0].removesuffix(".py")
        if module != "__init__":
            yield module, path


def _imported(code: str) -> Iterator[str]:
    """Names of Atlas that a file imports, without the first word: ``features.api`` or ``core.clock``."""
    for node in ast.walk(ast.parse(code)):
        if isinstance(node, ast.Import):
            yield from (alias.name.removeprefix("atlas.") for alias in node.names if alias.name.startswith("atlas."))
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and (node.module or "").split(".")[0] == "atlas":
            base = (node.module or "").removeprefix("atlas").removeprefix(".")
            inner = base.count(".") == 0 and not (ATLAS / f"{base}.py").is_file()
            yield from ([f"{base}.{alias.name}".strip(".") for alias in node.names] if inner else [base])


def _broken(module: str, code: str) -> list[str]:
    allowed = {module, *MAY_IMPORT.get(module, ()), *(() if module in EVERYBODY else EVERYBODY)}
    found: list[str] = []
    for name in _imported(code):
        owner, _, inside = name.partition(".")
        if module not in SEES_EVERYTHING and owner not in allowed:
            found.append(f"{name}: {module} does not depend on {owner}")
        elif owner not in EVERYBODY | {module} and inside != "api" and name not in SHARED:
            found.append(f"{name}: it is not the api of {owner}")
    return found


def test_every_module_has_its_place_in_the_table() -> None:
    assert {module for module, _ in _files()} <= MAY_IMPORT.keys() | SEES_EVERYTHING


@pytest.mark.parametrize(("module", "path"), list(_files()), ids=lambda value: str(value.relative_to(ATLAS)) if isinstance(value, Path) else "")
def test_a_module_only_imports_what_the_table_says(module: str, path: Path) -> None:
    assert _broken(module, path.read_text(encoding="utf-8")) == []


def test_the_table_is_really_looked_at() -> None:
    assert _broken("lake", "from atlas.features.api import views")
    assert _broken("features", "def f():\n    from atlas.models import api")
    assert _broken("serving", "from atlas.features.joins import last_state")
    assert _broken("serving", "from atlas.features import joins")
    assert _broken("core", "from atlas.runtime import Runtime")
    assert _broken("events", "import atlas.lake.api")
    assert not _broken("serving", "from atlas.features.matrix import build_matrix\nfrom atlas.models import api, metrics")
    assert not _broken("demo", "from atlas.lineage import api")
    assert _broken("demo", "from atlas.lineage import emitter")


def test_a_module_opens_without_loading_anything() -> None:
    """``__init__.py`` is only its docstring, so that finding the orders of a module costs nothing."""
    for path in ATLAS.rglob("*/__init__.py"):
        body = ast.parse(path.read_text(encoding="utf-8")).body
        assert len(body) == 1, path
        assert isinstance(body[0], ast.Expr), path


CLOCK = re.compile(r"\b(datetime|date)\.(now|utcnow|today)\(|\btime\.(time|time_ns|localtime|gmtime)\(|Timestamp\.(now|utcnow|today)\(")
"""``time.monotonic`` and ``time.perf_counter`` measure how long something takes, and stamp nothing."""
CLOCK_OF_SQL = re.compile(r"\b(now\(\)|current_timestamp|current_date|localtimestamp|today\(\)|get_current_time|run_started_at)", re.IGNORECASE)


def test_only_one_file_asks_what_time_it_is() -> None:
    assert [str(path.relative_to(ATLAS)) for _, path in _files() if CLOCK.search(path.read_text(encoding="utf-8"))] == ["core/clock.py"]


def test_no_query_asks_what_time_it_is() -> None:
    queries = [path for path in (ROOT / "transform").rglob("*") if path.suffix in {".sql", ".yml"} and not {"target", "logs"} & set(path.parts)]
    assert len(queries) > 15
    assert [path.name for path in queries if CLOCK_OF_SQL.search(path.read_text(encoding="utf-8"))] == []
    embedded = [path for _, path in _files() if re.search(CLOCK_OF_SQL.pattern.replace(r"now\(\)|", ""), path.read_text(encoding="utf-8"))]
    assert embedded == []


TRUTH = re.compile(r"""truth/|["']truth["']""")


def test_only_the_simulator_names_the_folder_of_the_truth() -> None:
    folders = [ROOT / name for name in ("src", "transform", "contracts", "schemas", "tools")]
    files = [path for folder in folders for path in folder.rglob("*") if path.is_file() and "__pycache__" not in path.parts]
    named = {path.relative_to(ROOT).parts[:3] for path in files if TRUTH.search(path.read_text(encoding="utf-8", errors="replace"))}
    assert named == {("src", "atlas", "simulator")}
