"""The workflows keep the rules that nobody would notice breaking: permissions, pinned actions, time limits, ``required``."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
FOLDER = ROOT / ".github" / "workflows"
NAMES = ("ci", "security", "integration", "java", "nightly", "release")
PINNED = re.compile(r"uses: (\./\S+|[\w./-]+@[0-9a-f]{40} # v\d+(\.\d+)*)$")


def _read(name: str) -> dict[str, Any]:
    return yaml.safe_load((FOLDER / f"{name}.yml").read_text(encoding="utf-8"))


def test_these_are_all_the_workflows() -> None:
    assert {path.stem for path in FOLDER.iterdir()} >= set(NAMES)


@pytest.mark.parametrize("path", sorted(FOLDER.glob("*.yml")), ids=lambda path: path.stem)
def test_an_action_is_fixed_by_its_commit_with_the_version_beside_it(path: Path) -> None:
    uses = [line.strip().removeprefix("- ") for line in path.read_text(encoding="utf-8").splitlines() if "uses:" in line]
    assert [line for line in uses if not PINNED.match(line)] == []


@pytest.mark.parametrize("path", sorted(FOLDER.glob("*.yml")), ids=lambda path: path.stem)
def test_a_workflow_only_reads_unless_one_job_needs_more(path: Path) -> None:
    workflow = _read(path.stem)
    assert workflow["permissions"] == {"contents": "read"}
    wider = {name for name, job in workflow["jobs"].items() if "permissions" in job}
    assert wider == ({"publish"} if path.stem == "release" else set())


@pytest.mark.parametrize("path", sorted(FOLDER.glob("*.yml")), ids=lambda path: path.stem)
def test_every_job_has_a_time_limit(path: Path) -> None:
    jobs = _read(path.stem)["jobs"]
    assert [name for name, job in jobs.items() if "uses" not in job and "timeout-minutes" not in job] == []


@pytest.mark.parametrize("path", sorted(FOLDER.glob("*.yml")), ids=lambda path: path.stem)
def test_an_order_that_fails_before_a_pipe_stops_the_job(path: Path) -> None:
    """Unless the shell is named, GitHub starts it without ``pipefail``, and only the last order of a pipe counts."""
    assert _read(path.stem)["defaults"] == {"run": {"shell": "bash"}}


def test_the_image_is_searched_for_secrets_and_only_one_file_is_left_out() -> None:
    """A false alarm is a reason to leave out the file that causes it, never the whole search."""
    orders = " ".join(str(step.get("run", "")) for step in _read("security")["jobs"]["image"]["steps"])
    assert "--scanners vuln,secret" in orders
    assert re.findall(r"--skip-(\w+) (\S+)", orders) == [
        ("files", "opt/atlas/.venv/lib/python3.12/site-packages/mlflow/utils/__pycache__/validation.cpython-312.pyc")
    ]


def test_required_waits_for_every_job_and_runs_even_if_one_fails() -> None:
    jobs = _read("ci")["jobs"]
    *_, last = jobs
    assert last == "required"
    assert set(jobs["required"]["needs"]) == jobs.keys() - {"required"}
    assert jobs["required"]["if"] == "always()"


def test_a_new_push_cancels_the_previous_run_only_in_a_pull_request() -> None:
    assert _read("ci")["concurrency"]["cancel-in-progress"] == "${{ github.event_name == 'pull_request' }}"


def test_dependabot_looks_after_what_there_is() -> None:
    updates = yaml.safe_load((ROOT / ".github" / "dependabot.yml").read_text(encoding="utf-8"))["updates"]
    assert {update["package-ecosystem"] for update in updates} >= {"github-actions", "uv", "docker"}
