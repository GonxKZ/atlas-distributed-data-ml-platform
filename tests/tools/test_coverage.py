"""The coverage of each module goes in the summary of the job. It is information: no number makes CI fail."""

from __future__ import annotations

from pathlib import Path

import pytest

from tools.ci import coverage

REPORT = """<?xml version="1.0" ?>
<coverage><packages><package><classes>
  <class filename="lake/local.py"><lines><line number="1" hits="1"/><line number="2" hits="0"/></lines></class>
  <class filename="lake/locks.py"><lines><line number="1" hits="3"/><line number="2" hits="1"/></lines></class>
  <class filename="runtime.py"><lines><line number="1" hits="1"/></lines></class>
  <class filename="lake/__init__.py"><lines/></class>
</classes></package></packages></coverage>
"""


def test_the_lines_are_added_up_by_module(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    report = tmp_path / "coverage.xml"
    report.write_text(REPORT, encoding="utf-8")
    assert coverage.main([str(report)]) == 0
    assert capsys.readouterr().out.splitlines() == [
        "| Module | Lines | Covered |",
        "|---|---:|---:|",
        "| lake | 4 | 75 % |",
        "| runtime | 1 | 100 % |",
        "| **all** | 5 | 80 % |",
    ]
