"""Each package of work leaves its lines in a file of its own, and a release puts them together."""

from __future__ import annotations

from pathlib import Path

import pytest

from tools import changelog

HEAD = "# Changelog\n\nIntroduction.\n\n## [Unreleased]\n\nSee `changes/`.\n"
FIRST = "### Added\n\n- One.\n- Two\n  lines.\n"
SECOND = "### Fixed\n\n- Three.\n\n### Added\n\n- Four.\n"


@pytest.fixture
def root(tmp_path: Path) -> Path:
    (tmp_path / "changes").mkdir()
    (tmp_path / "CHANGELOG.md").write_text(HEAD, encoding="utf-8")
    (tmp_path / "changes" / "P01.md").write_text(FIRST, encoding="utf-8")
    (tmp_path / "changes" / "P02.md").write_text(SECOND, encoding="utf-8")
    return tmp_path


def test_the_lines_are_joined_by_kind_and_the_files_go_away(root: Path) -> None:
    assert changelog.main(["join", "--root", str(root)]) == 0
    text = (root / "CHANGELOG.md").read_text(encoding="utf-8")
    assert text == "# Changelog\n\nIntroduction.\n\n## [Unreleased]\n\n### Added\n\n- One.\n- Two\n  lines.\n- Four.\n\n### Fixed\n\n- Three.\n"
    assert not list((root / "changes").glob("*.md"))


def test_joining_again_keeps_what_was_there(root: Path) -> None:
    changelog.main(["join", "--root", str(root)])
    (root / "changes" / "P03.md").write_text("### Fixed\n\n- Five.\n", encoding="utf-8")
    changelog.main(["join", "--root", str(root)])
    assert (root / "CHANGELOG.md").read_text(encoding="utf-8").endswith("### Fixed\n\n- Three.\n- Five.\n")


def test_a_release_takes_the_lines_and_its_notes_can_be_read(root: Path, capsys: pytest.CaptureFixture[str]) -> None:
    changelog.main(["release", "0.1.0", "--date", "2026-12-28", "--root", str(root)])
    text = (root / "CHANGELOG.md").read_text(encoding="utf-8")
    assert "## [Unreleased]\n\n## [0.1.0] - 2026-12-28\n\n### Added" in text
    capsys.readouterr()
    assert changelog.main(["notes", "0.1.0", "--root", str(root)]) == 0
    assert capsys.readouterr().out == "### Added\n\n- One.\n- Two\n  lines.\n- Four.\n\n### Fixed\n\n- Three.\n"
    with pytest.raises(SystemExit, match=r"0\.2\.0"):
        changelog.main(["notes", "0.2.0", "--root", str(root)])


@pytest.mark.parametrize("text", ["- A line without a kind.\n", "### Improved\n\n- One.\n", "### Added\n"])
def test_a_file_that_would_be_lost_is_refused(root: Path, text: str) -> None:
    (root / "changes" / "P04.md").write_text(text, encoding="utf-8")
    with pytest.raises(SystemExit, match=r"P04\.md"):
        changelog.main(["join", "--root", str(root)])
    assert (root / "changes" / "P01.md").exists(), "nothing is removed when a file is wrong"
