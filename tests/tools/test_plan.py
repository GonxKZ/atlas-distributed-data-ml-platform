"""The matrix of CI comes from the folders of ``tests/stack``, so adding a suite touches no workflow."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from tools.ci import plan

LAKE = """
title = "Tables"
when = ["pull_request", "nightly"]
paths = ["src/atlas/lake/**", "infra/stack/sql.yaml"]
timeout_minutes = 20
shards = 2
"""
SLOW = """
title = "Everything"
when = ["nightly"]
paths = ["src/**"]
timeout_minutes = 45
"""


@pytest.fixture
def root(tmp_path: Path) -> Path:
    for name, text in (("lake", LAKE), ("slow", SLOW)):
        folder = tmp_path / "tests" / "stack" / name
        folder.mkdir(parents=True)
        (folder / "suite.toml").write_text(text, encoding="utf-8")
        (folder / "compose.yaml").write_text("services: {}\n", encoding="utf-8")
    return tmp_path


def _names(root: Path, event: str, changed: list[str] | None) -> list[str]:
    return [f"{job['name']} {job['shard']}/{job['shards']}" for job in plan.matrix(plan.suites(root), event, changed)]


@pytest.mark.parametrize(
    "changed",
    ["src/atlas/lake/local.py", "src/atlas/lake/sql/names.py", "infra/stack/sql.yaml", "tests/stack/lake/test_names.py", "tools/ci/stack.py"],
)
def test_a_pull_request_runs_the_suites_of_what_it_touches(root: Path, changed: str) -> None:
    assert _names(root, "pull_request", ["README.md", changed]) == ["lake 1/2", "lake 2/2"]


def test_a_pull_request_that_touches_nothing_of_a_suite_runs_none(root: Path) -> None:
    assert _names(root, "pull_request", ["README.md", "src/atlas/lakes.py"]) == []


def test_without_a_base_to_compare_every_suite_of_a_pull_request_runs(root: Path) -> None:
    assert _names(root, "pull_request", None) == ["lake 1/2", "lake 2/2"]


def test_the_night_runs_everything(root: Path) -> None:
    assert _names(root, "nightly", None) == ["lake 1/2", "lake 2/2", "slow 1/1"]


@pytest.mark.parametrize(
    ("text", "reason"),
    [
        (LAKE.replace("shards = 2", "shards = 0"), "shards"),
        (LAKE.replace("timeout_minutes = 20\n", ""), "timeout_minutes"),
        (LAKE.replace('"nightly"', '"sometimes"'), "sometimes"),
        (LAKE + 'path = "x"\n', "path"),
        ("title = ", "suite.toml"),
    ],
)
def test_a_wrong_suite_stops_the_plan(root: Path, text: str, reason: str) -> None:
    (root / "tests" / "stack" / "lake" / "suite.toml").write_text(text, encoding="utf-8")
    with pytest.raises(SystemExit, match=reason) as error:
        plan.suites(root)
    assert "lake" in str(error.value)


def test_a_suite_needs_its_services(root: Path) -> None:
    (root / "tests" / "stack" / "lake" / "compose.yaml").unlink()
    with pytest.raises(SystemExit, match=r"lake.*compose\.yaml"):
        plan.suites(root)


def test_java_is_built_once_it_exists(root: Path, capsys: pytest.CaptureFixture[str]) -> None:
    plan.main(["--root", str(root), "--event", "nightly"])
    assert "java=false" in capsys.readouterr().out
    (root / "stream-job").mkdir()
    (root / "stream-job" / "pom.xml").write_text("<project/>", encoding="utf-8")
    plan.main(["--root", str(root), "--event", "nightly"])
    lines = dict(line.split("=", 1) for line in capsys.readouterr().out.splitlines())
    assert lines["java"] == "true"
    assert json.loads(lines["suites"])[0] == {"name": "lake", "shard": 1, "shards": 2, "timeout_minutes": 20}


def test_the_suites_of_this_repository_are_right() -> None:
    root = Path(__file__).resolve().parents[2]
    for suite in plan.suites(root):
        assert suite.paths, suite.name
        for pattern in suite.paths:
            assert any(root.glob(pattern)), f"{suite.name} waits for changes in {pattern}, which does not exist"
