"""A suite runs inside its network. If it fails its logs stay, and in any case its containers go away."""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

from tools.ci import stack

BROKEN = Path(__file__).parent / "broken_suite"


def _left(kind: str) -> str:
    order = {"containers": ["ps", "--all"], "volumes": ["volume", "ls"], "networks": ["network", "ls"]}[kind]
    done = subprocess.run(["docker", *order, "--quiet", "--filter", "name=atlas-broken_suite"], capture_output=True, text=True, check=True)
    return done.stdout


@pytest.mark.docker
def test_a_suite_that_fails_leaves_its_logs_and_nothing_running(tmp_path: Path, capfd: pytest.CaptureFixture[str]) -> None:
    assert stack.main(["run", str(BROKEN), "--logs", str(tmp_path), "--shard", "2/3", "--event", "nightly"]) == 7
    logs = tmp_path / "broken_suite-2"
    assert "the server got a strange request" in (logs / "server.log").read_text(encoding="utf-8")
    assert "part 2 of 3, nightly" in (logs / "tests.log").read_text(encoding="utf-8")
    assert "server" in (logs / "containers.txt").read_text(encoding="utf-8")
    assert "part 2 of 3, nightly" in capfd.readouterr().out, "whoever reads the job also sees it"
    assert [_left(kind) for kind in ("containers", "volumes", "networks")] == ["", "", ""]


@pytest.mark.docker
def test_a_suite_that_passes_leaves_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SUITE_EXIT", "0")
    assert stack.main(["run", str(BROKEN), "--logs", str(tmp_path)]) == 0
    assert not list(tmp_path.iterdir())
    assert _left("containers") == ""


def test_a_folder_without_a_suite_is_refused(tmp_path: Path) -> None:
    with pytest.raises(SystemExit, match=r"suite\.toml"):
        stack.main(["run", str(tmp_path)])


@pytest.mark.parametrize("shard", ["0/2", "3/2", "1", "a/b"])
def test_a_part_that_does_not_exist_is_refused(shard: str) -> None:
    with pytest.raises(SystemExit):
        stack.main(["run", str(BROKEN), "--shard", shard])
