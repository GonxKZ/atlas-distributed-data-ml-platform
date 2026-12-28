"""An accepted advisory has a reason and a date, and the day it expires the workflow fails."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

from tools.ci import exceptions

GOOD = """
piece = "lightgbm 4.7.0"

[[accepted]]
ids = ["CVE-2026-92786", "GHSA-fhjh-xqqj-cjf5"]
expires = 2027-03-28
reason = "Only models with the digest that training registered are loaded."
"""
TODAY = date(2027, 3, 27)


def _folder(tmp_path: Path, text: str = GOOD) -> Path:
    (tmp_path / "lightgbm.toml").write_text(text, encoding="utf-8")
    return tmp_path


def test_each_tool_gets_the_same_list(tmp_path: Path) -> None:
    accepted = exceptions.read(_folder(tmp_path), TODAY)
    assert exceptions.for_pip_audit(accepted) == ["--ignore-vuln", "CVE-2026-92786", "--ignore-vuln", "GHSA-fhjh-xqqj-cjf5"]
    assert exceptions.for_trivy(accepted).splitlines() == [
        "# lightgbm 4.7.0: Only models with the digest that training registered are loaded.",
        "CVE-2026-92786 exp:2027-03-28",
        "GHSA-fhjh-xqqj-cjf5 exp:2027-03-28",
    ]


def test_the_last_day_still_counts_and_the_next_one_does_not(tmp_path: Path) -> None:
    folder = _folder(tmp_path)
    assert exceptions.read(folder, date(2027, 3, 28))
    with pytest.raises(SystemExit, match=r"lightgbm\.toml.*CVE-2026-92786.*2027-03-28"):
        exceptions.read(folder, date(2027, 3, 29))


@pytest.mark.parametrize(
    ("text", "problem"),
    [
        (GOOD.replace("Only models with the digest that training registered are loaded.", "  "), "reason"),
        (GOOD.replace("expires = 2027-03-28\n", ""), "expires"),
        (GOOD.replace("2027-03-28", '"soon"'), "expires"),
        (GOOD.replace("2027-03-28", "2029-03-28"), "a year"),
        (GOOD.replace('"CVE-2026-92786", ', '"lightgbm", '), "lightgbm"),
        (GOOD.replace('piece = "lightgbm 4.7.0"', ""), "piece"),
        (GOOD + "because = 1\n", "because"),
    ],
)
def test_an_exception_that_does_not_explain_itself_is_refused(tmp_path: Path, text: str, problem: str) -> None:
    with pytest.raises(SystemExit, match=problem):
        exceptions.read(_folder(tmp_path, text), TODAY)


def test_the_exceptions_of_this_repository_are_written_down() -> None:
    folder = Path(__file__).resolve().parents[2] / "security" / "exceptions"
    accepted = exceptions.read(folder, date(2026, 12, 28))
    assert {item.piece.split()[0] for item in accepted} >= {"lightgbm", "pillow"}
