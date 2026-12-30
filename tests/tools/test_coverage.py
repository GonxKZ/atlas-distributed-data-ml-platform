"""The coverage of each module goes in the summary of the job. It is information: no number makes CI fail."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from tools.ci import coverage

REPORT = {
    "files": {
        "src/atlas/lake/local.py": {"summary": {"num_statements": 2, "covered_lines": 1}},
        "src/atlas/lake/locks.py": {"summary": {"num_statements": 2, "covered_lines": 2}},
        "src/atlas/runtime.py": {"summary": {"num_statements": 1, "covered_lines": 1}},
        "src/atlas/lake/__init__.py": {"summary": {"num_statements": 0, "covered_lines": 0}},
        "src/atlas/quality/__init__.py": {"summary": {"num_statements": 0, "covered_lines": 0}},
    }
}


def test_the_lines_are_added_up_by_module(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    report = tmp_path / "coverage.json"
    report.write_text(json.dumps(REPORT), encoding="utf-8")
    assert coverage.main([str(report)]) == 0
    assert capsys.readouterr().out.splitlines() == [
        "| Module | Lines | Covered |",
        "|---|---:|---:|",
        "| lake | 4 | 75 % |",
        "| runtime | 1 | 100 % |",
        "| **all** | 5 | 80 % |",
    ]
